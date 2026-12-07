import { describe, expect, it } from 'vitest'
import { readAgentSessionFailureFact } from '../../../../shared/agent-session/failures/agent-session-failure'
import { agentJournalItemKey } from '../../../../shared/agent-session/journal/agent-session-journal-item-key'
import type { AgentJournalItemIdentity } from '../../../../shared/agent-session/journal/agent-session-journal-identity'
import type {
  AgentJournalItemBody,
  AgentJournalTurnLifecycle
} from '../../../../shared/agent-session/journal/agent-session-journal-types'
import { connectorReplyTurnOutcome } from '../../../../shared/agent-session/journal/journal-connector-reply-turn'
import { readAgentJournalTurn } from '../../../../shared/agent-session/lifecycle/records/agent-session-turn-record'
import type { StructuredAgentSessionEventSink } from '../../../native-chat/agent-session-wire/journal-ingress/structured-agent-session-event-sink'
import type {
  ClaudeStreamJsonConnection,
  ClaudeStreamJsonConnectionHandlers
} from '../../claude-stream-json-connection'
import { ClaudeStructuredSessionAdapter } from '../claude-structured-session-adapter'
import type { ClaudeLateDispatchOutcome } from '../claude-structured-dispatch-state'
import { CLAUDE_STRUCTURED_BASE_OPTIONS } from '../launch/claude-structured-launch-resolution'
import { keptClaudeTurn } from '../../relay/claude-kept-turn'
import { createClaudeJournalTranslator } from './claude-structured-journal-translation'
import { claudeTurnLifecycleIdentity } from '../turns/claude-turn-lifecycle-item'
import { agentSessionSendBodyFingerprint } from '../../../../shared/agent-session/requests/structured-agent-session-send-mutation'
import { ensureAgentSessionAttachmentClaimTables } from '../../../native-chat/agent-session-attachments/agent-session-attachment-claims'
import { runJournalTransaction } from '../../../native-chat/agent-session-journal/database/journal-database'
import { applyJournalDomainDispatch } from '../../../native-chat/agent-session-journal/journal-domain-dispatch'
import { migrateJournalDomainSchema } from '../../../native-chat/agent-session-journal/journal-domain-schema'
import { journalDomainSubmission } from '../../../native-chat/agent-session-journal/journal-domain-status-inputs'
import { applyJournalDomainSubmission } from '../../../native-chat/agent-session-journal/journal-domain-submission-admission'
import { readJournalDomainTurnAttribution } from '../../../native-chat/agent-session-journal/journal-domain-turn-attribution'
import { journalVisibleItem } from '../../../native-chat/agent-session-journal/journal-sql-item-reads'
import { JournalSqlScope } from '../../../native-chat/agent-session-journal/journal-sql-scope'
import { runJournalSqlSteps } from '../../../native-chat/agent-session-journal/journal-sql-steps'
import type { JournalWriterStep } from '../../../native-chat/agent-session-journal/writing/journal-writer-step'
import Database from '../../../sqlite/sync-database'

const SESSION = '00000000-0000-4000-8000-00000000c1a1'

const root = { session_id: SESSION, parent_tool_use_id: null }
const chatIdentity = {
  sessionId: 'chat-1',
  workspaceId: 'workspace-1',
  hostId: 'local',
  agent: 'claude' as const,
  providerHandle: null
}
const groupPrompt = () => ({
  kind: 'message' as const,
  role: 'user' as const,
  blocks: [{ type: 'text' as const, text: 'Reply in group' }]
})

function sentUuid(message: Record<string, unknown> | undefined): string {
  if (typeof message?.uuid !== 'string') {
    throw new Error('expected dispatched Claude message to carry a string uuid')
  }
  return message.uuid
}

function openHarness(options?: {
  holdInterrupt?: boolean
  sink?: StructuredAgentSessionEventSink
  onReceipt?: (settlement: ClaudeLateDispatchOutcome) => void
}) {
  let handlers: ClaudeStreamJsonConnectionHandlers = {}
  const sent: Record<string, unknown>[] = []
  const writes: { identity: AgentJournalItemIdentity; body: AgentJournalItemBody }[] = []
  const itemsById = new Map<string, AgentJournalItemBody>()
  const lateSettlements: ({ sessionId: string } & ClaudeLateDispatchOutcome)[] = []

  const sink: StructuredAgentSessionEventSink = {
    appendItem: (identity, body) => {
      writes.push({ identity, body })
      itemsById.set(agentJournalItemKey(identity), body)
    },
    appendTombstone: () => {},
    publish: () => {}
  }

  let tick = 10_000
  const adapter = new ClaudeStructuredSessionAdapter({
    now: () => tick,
    onDispatchSettledLate: (settlement) => {
      lateSettlements.push(settlement)
      options?.onReceipt?.(settlement)
    },
    resolveLaunch: async () => ({
      pathToClaudeCodeExecutable: '/usr/local/bin/claude',
      options: { ...CLAUDE_STRUCTURED_BASE_OPTIONS, sessionId: SESSION },
      cwd: '/tmp/claude-steer-handoff',
      claudeConfigDir: '/tmp/claude-steer-handoff-config',
      providerSessionId: SESSION,
      resumeLeafUuid: null,
      resumesTranscript: false,
      cliFlag: async () => 'supported',
      continuesChain: false
    }),
    openConnection: async (_launch, connectionHandlers) => {
      handlers = connectionHandlers ?? {}
      const connection: ClaudeStreamJsonConnection = {
        pid: 4242,
        spawned: Promise.resolve(),
        closed: false,
        exitVerdict: { root: 'live', tree: 'live' },
        send: async (message, beforeDispatch) => {
          if (beforeDispatch) {
            await beforeDispatch()
          }
          sent.push(message)
        },
        close: async () => true,
        interrupt: () =>
          options?.holdInterrupt ? new Promise(() => {}) : Promise.resolve(undefined),
        cancelAsyncMessage: async () => false,
        setModel: async () => {},
        setPermissionMode: async () => {},
        applyFlagSettings: async () => {},
        stopTask: async () => {},
        backgroundTask: async () => false,
        supportedModels: async () => [],
        mcpServerStatus: async () => [],
        initializationResult: async () => ({
          commands: [],
          output_style: 'default',
          available_output_styles: ['default'],
          models: [],
          account: {}
        }),
        getSettings: async () => ({}),
        getContextUsage: async () => ({
          categories: [],
          totalTokens: 0,
          maxTokens: 200_000,
          rawMaxTokens: 200_000,
          percentage: 0,
          model: 'claude-haiku-4-5-20251001',
          isAutoCompactEnabled: true,
          memoryFiles: [],
          mcpTools: [],
          agents: []
        }),
        renameSession: async () => {}
      }
      return connection
    }
  })

  const emit = (at: number, message: Record<string, unknown>) => {
    tick = at
    handlers.onMessage?.({ ...root, ...message })
  }

  const startSession = async () => {
    await adapter.acquire({
      identity: chatIdentity,
      fence: 1,
      spawnToken: 'spawn-1',
      events: options?.sink ?? sink
    })
  }

  const openFirstTurn = async (): Promise<string> => {
    await adapter.dispatch({
      sessionId: 'chat-1',
      clientMessageId: 'client-1',
      body: { kind: 'message', role: 'user', blocks: [{ type: 'text', text: 'merge it' }] },
      fence: 1
    })
    const promptUuid = sentUuid(sent[0])
    emit(10_747, {
      type: 'system',
      subtype: 'session_state_changed',
      state: 'running',
      uuid: 'st-1'
    })
    emit(10_750, {
      type: 'command_lifecycle',
      command_uuid: promptUuid,
      state: 'queued',
      uuid: 'lc-1'
    })
    emit(10_755, {
      type: 'command_lifecycle',
      command_uuid: promptUuid,
      state: 'started',
      uuid: 'lc-2'
    })
    emit(10_770, {
      type: 'system',
      subtype: 'init',
      model: 'claude-haiku-4-5-20251001',
      permissionMode: 'default',
      uuid: 'init-1'
    })
    emit(10_787, { type: 'system', subtype: 'status', status: 'requesting', uuid: 'status-1' })
    emit(11_872, {
      type: 'user',
      uuid: promptUuid,
      isReplay: true,
      message: { role: 'user', content: [{ type: 'text', text: 'merge it' }] }
    })
    emit(11_873, {
      type: 'stream_event',
      uuid: 'se-1',
      event: {
        type: 'message_start',
        message: {
          id: 'msg_1',
          type: 'message',
          role: 'assistant',
          model: 'claude-haiku-4-5-20251001',
          content: []
        }
      }
    })
    emit(11_873, {
      type: 'stream_event',
      uuid: 'se-2',
      event: {
        type: 'content_block_start',
        index: 0,
        content_block: { type: 'thinking', thinking: '' }
      }
    })
    return promptUuid
  }

  const turnWrites = (): AgentJournalTurnLifecycle[] =>
    writes.flatMap((write) => {
      const turn = readAgentJournalTurn(write.body)
      return turn ? [turn] : []
    })

  const finalTurns = (): AgentJournalTurnLifecycle[] =>
    [...itemsById.values()].flatMap((body) => {
      const turn = readAgentJournalTurn(body)
      return turn ? [turn] : []
    })

  const failureKinds = (): (string | undefined)[] =>
    [...itemsById.values()].flatMap((body) =>
      body.kind === 'status' && body.tone === 'error'
        ? [readAgentSessionFailureFact('failure' in body ? body.failure : undefined)?.kind]
        : []
    )

  return {
    adapter,
    sent,
    emit,
    startSession,
    openFirstTurn,
    turnWrites,
    finalTurns,
    failureKinds,
    lateSettlements
  }
}

describe('Claude turn ownership across output and send echoes', () => {
  const echo = (h: ReturnType<typeof openHarness>, at: number, uuid: string) =>
    h.emit(at, {
      type: 'user',
      uuid,
      isReplay: true,
      message: { role: 'user', content: groupPrompt().blocks }
    })

  const reply = (h: ReturnType<typeof openHarness>, at: number, input?: string) =>
    h.emit(at, {
      type: 'assistant',
      uuid: 'assistant-a',
      user_message_uuid: input,
      message: { role: 'assistant', content: [{ type: 'text', text: 'Reply' }] }
    })

  async function dispatch(h: ReturnType<typeof openHarness>, number: number): Promise<string> {
    await h.adapter.dispatch({
      sessionId: 'chat-1',
      clientMessageId: `group-post-${number}`,
      body: groupPrompt(),
      requestedAt: 10_000 + number,
      fence: 1
    })
    return sentUuid(h.sent[number - 1])
  }

  it('owns both consecutive turns when a result is the first receipt', async () => {
    const h = openHarness()
    await h.startSession()
    try {
      for (const number of [1, 2]) {
        const uuid = await dispatch(h, number)
        h.emit(11_000 + number * 10, {
          type: 'assistant',
          uuid: `assistant-${number}`,
          message: { role: 'assistant', content: [{ type: 'text', text: `Reply ${number}` }] }
        })
        h.emit(11_001 + number * 10, {
          type: 'result',
          subtype: 'success',
          uuid: `result-${number}`,
          ...(number === 1 ? { user_message_uuid: uuid } : { user_message_uuids: [uuid] })
        })
      }
      expect(h.lateSettlements).toMatchObject([
        {
          clientMessageId: 'group-post-1',
          providerIdentity: { uuid: 'result-1' },
          answeredInTurn: { via: 'start' }
        },
        {
          clientMessageId: 'group-post-2',
          providerIdentity: { uuid: sentUuid(h.sent[1]) },
          answeredInTurn: { via: 'start' }
        }
      ])
      expect(h.finalTurns()).toMatchObject([
        { turnId: 'assistant-1', userItemId: 'orca:group-post-1', outcome: 'success' },
        { turnId: 'assistant-2', userItemId: 'orca:group-post-2', outcome: 'success' }
      ])
    } finally {
      await h.adapter.closeAll()
    }
  })

  it.each([
    { scenario: 'correlated output', correlated: true, foldedStarted: false, earlyVia: ['steer'] },
    { scenario: 'uncorrelated output', correlated: false, foldedStarted: false, earlyVia: [] },
    {
      scenario: 'a started folded send',
      correlated: true,
      foldedStarted: true,
      earlyVia: ['steer']
    }
  ])(
    'a folded echo cannot steal the opener with $scenario',
    async ({ correlated, foldedStarted, earlyVia }) => {
      const h = openHarness()
      await h.startSession()
      try {
        const a = await dispatch(h, 1)
        const b = await dispatch(h, 2)
        if (foldedStarted) {
          h.emit(10_999, { type: 'command_lifecycle', command_uuid: b, state: 'started' })
        }
        reply(h, 11_000, correlated ? a : undefined)
        echo(h, 11_001, b)
        expect(
          h.lateSettlements.map(
            (receipt) => 'providerIdentity' in receipt && receipt.answeredInTurn?.via
          )
        ).toEqual(earlyVia)
        h.emit(11_002, {
          type: 'result',
          subtype: 'success',
          uuid: 'folded-result',
          user_message_uuid: a,
          user_message_uuids: [a, b]
        })
        expect(h.lateSettlements).toMatchObject([
          { clientMessageId: 'group-post-2', answeredInTurn: { via: 'steer' } },
          { clientMessageId: 'group-post-1', answeredInTurn: { via: 'start' } }
        ])
        expect(h.finalTurns()).toMatchObject([
          { turnId: 'assistant-a', userItemId: 'orca:group-post-1', outcome: 'success' }
        ])
      } finally {
        await h.adapter.closeAll()
      }
    }
  )

  it.each(['uncorrelated result', 'connection close'] as const)(
    'preserves both exact delivery receipts through %s without guessing the opener',
    async (boundary) => {
      const h = openHarness()
      try {
        await h.startSession()
        const a = await dispatch(h, 1)
        const b = await dispatch(h, 2)
        reply(h, 11_000)
        echo(h, 11_001, b)
        echo(h, 11_002, a)
        if (boundary === 'uncorrelated result') {
          h.emit(11_003, { type: 'result', subtype: 'success', uuid: 'result' })
        } else {
          await h.adapter.closeAll()
        }
        expect(
          h.lateSettlements
            .map(
              (r) =>
                'providerIdentity' in r && [r.clientMessageId, r.providerIdentity, r.answeredInTurn]
            )
            .sort()
        ).toEqual([
          ['group-post-1', { provider: 'claude', sessionId: SESSION, uuid: a }, undefined],
          ['group-post-2', { provider: 'claude', sessionId: SESSION, uuid: b }, undefined]
        ])
      } finally {
        await h.adapter.closeAll()
      }
    }
  )

  it.each([11_001, 11_003])(
    'only the named input owns output when B echoes first (A echo at %i)',
    async (aAt) => {
      const h = openHarness()
      try {
        await h.startSession()
        const a = await dispatch(h, 1)
        const b = await dispatch(h, 2)
        echo(h, 11_000, b)
        const frames = [() => echo(h, aAt, a), () => reply(h, 11_002, a)]
        for (const emit of aAt < 11_002 ? frames : frames.toReversed()) {
          emit()
        }
        h.emit(11_004, { type: 'result', subtype: 'success', uuid: 'result' })
        expect(h.finalTurns()).toMatchObject([
          { userItemId: 'orca:group-post-1', outcome: 'success' }
        ])
        expect(h.lateSettlements).toHaveLength(2)
        const receipt = h.lateSettlements.find((r) => r.clientMessageId === 'group-post-1')
        expect(receipt).toMatchObject({
          providerIdentity: { uuid: a },
          answeredInTurn: { via: 'start' }
        })
      } finally {
        await h.adapter.closeAll()
      }
    }
  )

  it('keeps the stream opener readable by turn index after a kept Claude resumes', async () => {
    const db = new Database(':memory:')
    const target = { sessionId: 'chat-1', epoch: 'epoch', ownerToken: 'owner' }
    const scope = new JournalSqlScope(db, target.sessionId, target.epoch)
    const turnIdentity = claudeTurnLifecycleIdentity(SESSION, 'stream-1')
    const turnItemId = agentJournalItemKey(turnIdentity)
    const body = groupPrompt()
    let savedAt = 10_000
    const write = (step: JournalWriterStep) => {
      const result = runJournalTransaction(db, () =>
        runJournalSqlSteps(db, { target, operation: { kind: 'steps', steps: [step] } }, savedAt++)
      )
      expect(result.value.failure).toBeUndefined()
      return { accepted: true as const }
    }
    const sink: StructuredAgentSessionEventSink = {
      appendItem: (identity, body, options) => {
        write({
          kind: 'item',
          identity,
          body,
          options: { ...options, fence: 1 },
          reservedBytes: 8192
        })
      },
      tryReviseResolvedItem: (reservedBytes, resolution, options) =>
        write({
          kind: 'resolved-item',
          reservedBytes,
          resolution,
          options: { ...options, fence: 1 }
        }),
      appendTombstone: () => {},
      publish: () => {}
    }
    const h = openHarness({
      sink,
      onReceipt: (settlement) => {
        if ('providerIdentity' in settlement) {
          runJournalTransaction(db, () =>
            applyJournalDomainDispatch(
              db,
              target,
              {
                kind: 'late-dispatch',
                input: { ...settlement, fence: 1, state: 'accepted' }
              },
              savedAt++
            )
          )
        }
      }
    })
    try {
      migrateJournalDomainSchema(db)
      ensureAgentSessionAttachmentClaimTables(db)
      db.prepare(`INSERT INTO journal_chat_state(session_id,workspace_id,epoch,last_sequence,highest_fence)
        VALUES('chat-1','workspace-1','epoch',0,1)`).run()
      runJournalTransaction(db, () =>
        applyJournalDomainSubmission(
          db,
          '',
          target,
          {
            kind: 'submission',
            input: {
              clientMessageId: 'group-post-1',
              body,
              payloadFingerprint: agentSessionSendBodyFingerprint(target.sessionId, body),
              fence: 1,
              origin: 'client',
              source: { kind: 'user' },
              handoverRecorded: true
            }
          },
          { identity: chatIdentity },
          savedAt++
        )
      )
      await h.startSession()
      const uuid = await dispatch(h, 1)
      h.emit(11_000, {
        type: 'stream_event',
        uuid: 'stream-1',
        event: {
          type: 'message_start',
          message: { id: 'msg_1', role: 'assistant', content: [] }
        }
      })
      echo(h, 11_001, uuid)
      expect(journalDomainSubmission(scope, 'group-post-1')).toMatchObject({
        dispatchState: 'accepted',
        answeredInTurn: { via: 'start' }
      })
      const running = journalVisibleItem(db, scope.prefix, turnItemId)
      if (!running) {
        throw new Error('missing saved turn')
      }
      const kept = keptClaudeTurn([running], SESSION)
      if (kept?.kind !== 'turn') {
        throw new Error('expected a kept running turn')
      }
      const resumed = createClaudeJournalTranslator({ sink })
      try {
        resumed.adoptKept({
          turn: kept.turn,
          tools: [],
          backgroundTasks: [],
          subagentLaunches: new Map()
        })
        resumed.handle({
          type: 'message',
          sessionId: target.sessionId,
          observedAt: 11_002,
          message: {
            ...root,
            type: 'result',
            subtype: 'success',
            uuid: 'resumed-result',
            user_message_uuid: uuid
          }
        })
        const ended = journalVisibleItem(db, scope.prefix, turnItemId)
        expect(ended?.body).toMatchObject({ state: 'completed', outcome: 'success' })
        const attribution = readJournalDomainTurnAttribution(scope, 'stream-1', ended!.sequence)
        expect(attribution.opener?.itemId).toBe('orca:group-post-1')
        expect(attribution.messages?.map((item) => item.itemId)).toEqual(['orca:group-post-1'])
      } finally {
        resumed.dispose()
      }
    } finally {
      await h.adapter.closeAll()
      db.close()
    }
  })
})

describe('Claude steer handoff when a steer aborts before assistant output', () => {
  it('replays Trial 1 frames as one steered turn instead of a cancelled stop', async () => {
    const h = openHarness()
    await h.startSession()
    const promptUuid = await h.openFirstTurn()

    await expect(
      h.adapter.dispatch({
        sessionId: 'chat-1',
        clientMessageId: 'client-2',
        body: {
          kind: 'message',
          role: 'user',
          blocks: [{ type: 'text', text: 'also fix coderabbit issues' }]
        },
        fence: 1
      })
    ).resolves.toMatchObject({ state: 'admitted' })
    const steerUuid = sentUuid(h.sent[1])
    expect(h.sent[1]).toMatchObject({ uuid: steerUuid, priority: 'now' })

    // Captured Trial 1 frames: steer aborts streaming before any assistant message is written.
    h.emit(11_980, {
      type: 'command_lifecycle',
      command_uuid: steerUuid,
      state: 'queued',
      uuid: 'lc-3'
    })
    h.emit(11_982, {
      type: 'stream_event',
      uuid: 'se-3',
      event: { type: 'content_block_stop', index: 0 }
    })
    h.emit(11_982, {
      type: 'stream_event',
      uuid: 'se-4',
      event: { type: 'message_delta', delta: { stop_reason: null } }
    })
    h.emit(11_982, {
      type: 'stream_event',
      uuid: 'se-5',
      event: { type: 'message_stop' }
    })
    h.emit(11_983, {
      type: 'result',
      subtype: 'error_during_execution',
      is_error: true,
      terminal_reason: 'aborted_streaming',
      duration_ms: 1233,
      num_turns: 1,
      uuid: 'res-1',
      user_message_uuid: promptUuid,
      errors: ['[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=null']
    })

    // Turn 1 must stay open across the steer-induced abort, never writing a cancellation.
    expect(h.turnWrites().some((turn) => turn.outcome === 'cancellation')).toBe(false)
    expect(h.finalTurns()).toHaveLength(1)
    expect(h.finalTurns()[0]).toMatchObject({ state: 'running' })

    h.emit(11_985, {
      type: 'command_lifecycle',
      command_uuid: promptUuid,
      state: 'cancelled',
      uuid: 'lc-4'
    })
    h.emit(11_986, {
      type: 'command_lifecycle',
      command_uuid: steerUuid,
      state: 'started',
      uuid: 'lc-5'
    })
    h.emit(11_990, {
      type: 'system',
      subtype: 'init',
      model: 'claude-haiku-4-5-20251001',
      permissionMode: 'default',
      uuid: 'init-2'
    })
    h.emit(11_997, { type: 'system', subtype: 'status', status: 'requesting', uuid: 'status-2' })
    h.emit(12_884, {
      type: 'user',
      uuid: steerUuid,
      isReplay: true,
      message: { role: 'user', content: [{ type: 'text', text: 'also fix coderabbit issues' }] }
    })
    h.emit(13_660, {
      type: 'assistant',
      uuid: 'asst-1',
      message: {
        id: 'msg_2',
        role: 'assistant',
        model: 'claude-haiku-4-5-20251001',
        content: [{ type: 'text', text: 'ALPHA' }]
      }
    })
    h.emit(13_666, {
      type: 'result',
      subtype: 'success',
      is_error: false,
      terminal_reason: 'completed',
      duration_ms: 1680,
      num_turns: 1,
      result: 'ALPHA',
      uuid: 'res-2',
      user_message_uuid: steerUuid
    })
    h.emit(13_667, {
      type: 'command_lifecycle',
      command_uuid: steerUuid,
      state: 'completed',
      uuid: 'lc-6'
    })
    h.emit(13_668, {
      type: 'system',
      subtype: 'session_state_changed',
      state: 'idle',
      uuid: 'st-2'
    })

    const turns = h.finalTurns()
    expect(turns).toHaveLength(1)
    expect(turns[0]).toMatchObject({ state: 'completed', outcome: 'success' })
    expect(h.turnWrites().some((turn) => turn.outcome === 'cancellation')).toBe(false)

    const steerSettlement = h.lateSettlements.find(
      (settlement) => settlement.clientMessageId === 'client-2'
    )
    expect(steerSettlement).toMatchObject({
      clientMessageId: 'client-2',
      answeredInTurn: { via: 'steer' }
    })

    expect(
      connectorReplyTurnOutcome({
        outcome: turns[0]!.outcome!,
        steered: turns[0]!.steered,
        prose: 'ALPHA',
        bot: true
      })
    ).toEqual({ outcome: 'answered', prose: 'ALPHA' })
  })

  it('still cancels a turn on a real user Stop that ends in idle', async () => {
    const h = openHarness()
    await h.startSession()
    const promptUuid = await h.openFirstTurn()

    h.emit(12_100, {
      type: 'result',
      subtype: 'error_during_execution',
      is_error: true,
      terminal_reason: 'aborted_streaming',
      duration_ms: 1200,
      num_turns: 1,
      uuid: 'res-stop',
      user_message_uuid: promptUuid
    })
    h.emit(12_105, {
      type: 'system',
      subtype: 'session_state_changed',
      state: 'idle',
      uuid: 'st-idle'
    })

    const turns = h.finalTurns()
    expect(turns).toHaveLength(1)
    expect(turns[0]).toMatchObject({ state: 'interrupted', outcome: 'cancellation' })
    expect(turns[0]!.steered).toBeUndefined()
    expect(
      connectorReplyTurnOutcome({
        outcome: turns[0]!.outcome!,
        steered: turns[0]!.steered,
        prose: '',
        bot: true
      })
    ).toEqual({ outcome: 'cancelled' })
  })

  it('still cancels a held steered turn if a Stop makes the session go idle before the steer runs', async () => {
    const h = openHarness()
    await h.startSession()
    const promptUuid = await h.openFirstTurn()

    await h.adapter.dispatch({
      sessionId: 'chat-1',
      clientMessageId: 'client-2',
      body: { kind: 'message', role: 'user', blocks: [{ type: 'text', text: 'steer' }] },
      fence: 1
    })
    const steerUuid = sentUuid(h.sent[1])

    h.emit(11_983, {
      type: 'result',
      subtype: 'error_during_execution',
      is_error: true,
      terminal_reason: 'aborted_streaming',
      duration_ms: 1233,
      num_turns: 1,
      uuid: 'res-1',
      user_message_uuid: promptUuid
    })
    h.emit(11_990, {
      type: 'command_lifecycle',
      command_uuid: steerUuid,
      state: 'cancelled',
      uuid: 'lc-cancel-steer'
    })
    h.emit(12_000, {
      type: 'system',
      subtype: 'session_state_changed',
      state: 'idle',
      uuid: 'st-idle-after-stop'
    })

    const turns = h.finalTurns()
    expect(turns).toHaveLength(1)
    expect(turns[0]).toMatchObject({ state: 'interrupted', outcome: 'cancellation' })
    expect(turns[0]!.steered).toBeUndefined()
    expect(
      connectorReplyTurnOutcome({
        outcome: turns[0]!.outcome!,
        steered: turns[0]!.steered,
        prose: '',
        bot: true
      })
    ).toEqual({ outcome: 'cancelled' })
  })

  it('still reports notSignedIn when a 401 auth-retry interrupt lands while a steer waiter is queued', async () => {
    const h = openHarness({ holdInterrupt: true })
    await h.startSession()
    const promptUuid = await h.openFirstTurn()

    await h.adapter.dispatch({
      sessionId: 'chat-1',
      clientMessageId: 'client-2',
      body: { kind: 'message', role: 'user', blocks: [{ type: 'text', text: 'steer' }] },
      fence: 1
    })

    // Attempt 3 of a 401 retry triggers Orca's auth-retry interrupt while the steer waiter is still live.
    h.emit(12_050, {
      type: 'system',
      subtype: 'api_retry',
      attempt: 3,
      max_retries: 10,
      error_status: 401,
      error: 'authentication_failed',
      uuid: 'retry-401'
    })
    h.emit(12_060, {
      type: 'result',
      subtype: 'error_during_execution',
      is_error: true,
      terminal_reason: 'aborted_streaming',
      duration_ms: 1250,
      num_turns: 1,
      uuid: 'res-auth',
      user_message_uuid: promptUuid
    })

    expect(h.failureKinds()).toEqual(['notSignedIn'])
    expect(h.finalTurns()).toHaveLength(1)
    expect(h.finalTurns()[0]).toMatchObject({ state: 'completed', outcome: 'failure' })
  })
})
