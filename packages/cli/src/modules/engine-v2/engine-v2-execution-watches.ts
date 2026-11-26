import { Time } from '@n8n/constants';
import { Service } from '@n8n/di';
import type { LifecycleEvent } from '@n8n/engine';
import { UnexpectedError } from '@n8n/errors';
import type { TerminalExecutionStatus } from 'n8n-workflow';

import { EngineV2LifecycleSubscriptions } from './engine-lifecycle-event-subscriptions';

/**
 * What a waiting execution waits for, from its `execution:waiting` event.
 * Holds only the fields that the control plane uses, so a new event field
 * does not get to the callers by accident.
 */
export type EngineV2ExecutionWait = {
	/** When the execution started to wait, ISO-8601. */
	at: string;
	/** A waiting step accepts a resume request. */
	awaitsRequest: boolean;
	/** The latest deadline among the waiting steps that only a deadline can end, ISO-8601. */
	lastDeadline?: string;
};

export type EngineV2WatchOutcome =
	| { kind: 'finished'; status: TerminalExecutionStatus }
	| { kind: 'waiting'; wait: EngineV2ExecutionWait }
	| { kind: 'timeout' }
	| { kind: 'aborted' };

export type EngineV2WatchWaitOptions = {
	timeoutMs: number;
	abortSignal?: AbortSignal;
};

const MAX_WAIT_TIMEOUT_MS = Time.days.toMilliseconds;

export interface EngineV2ExecutionWatch {
	/**
	 * Resolves when the execution ends or starts to wait, the time runs out, the
	 * signal aborts, or the watch stops. Does not stop the watch or cancel the run.
	 * `timeoutMs` is required: delivery is best effort, so the end event can be lost.
	 *
	 * @throws {UnexpectedError} If `timeoutMs` is more than 24 hours.
	 */
	wait(options: EngineV2WatchWaitOptions): Promise<EngineV2WatchOutcome>;
	/** Ends the watch and resolves each pending wait as `aborted`. */
	stop(): void;
}

const FINISHED_STATUS: Partial<Record<LifecycleEvent['type'], TerminalExecutionStatus>> = {
	'execution:completed': 'success',
	'execution:failed': 'error',
	'execution:cancelled': 'canceled',
};

class ExecutionWatch implements EngineV2ExecutionWatch {
	private outcome?: EngineV2WatchOutcome;

	/**
	 * The latest wait that arrived while no `wait` call was pending. The next call
	 * gets it, unless a step starts before.
	 */
	private unreportedWait?: EngineV2ExecutionWait;

	private removeListener?: () => void;

	private readonly waiters = new Set<(outcome: EngineV2WatchOutcome) => void>();

	constructor(private readonly onEnd: () => void) {}

	/** The end can arrive before `listen` returns the remove function. */
	attach(removeListener: () => void): void {
		if (this.outcome) removeListener();
		else this.removeListener = removeListener;
	}

	receive(event: LifecycleEvent): void {
		const status = FINISHED_STATUS[event.type];
		if (status !== undefined) {
			this.end({ kind: 'finished', status });
		} else if (event.type === 'execution:waiting') {
			this.report({
				at: event.at,
				awaitsRequest: event.awaitsRequest,
				...(event.lastDeadline ? { lastDeadline: event.lastDeadline } : {}),
			});
		} else if (event.type === 'step:started') {
			this.unreportedWait = undefined;
		}
	}

	async wait({ timeoutMs, abortSignal }: EngineV2WatchWaitOptions): Promise<EngineV2WatchOutcome> {
		if (timeoutMs > MAX_WAIT_TIMEOUT_MS) {
			throw new UnexpectedError('The wait timeout must not be more than 24 hours', {
				extra: { timeoutMs },
			});
		}
		if (this.outcome) return this.outcome;
		if (abortSignal?.aborted) return { kind: 'aborted' };

		const wait = this.unreportedWait;
		if (wait) {
			this.unreportedWait = undefined;
			return { kind: 'waiting', wait };
		}

		return await new Promise((resolve) => {
			const settle = (outcome: EngineV2WatchOutcome) => {
				clearTimeout(timer);
				abortSignal?.removeEventListener('abort', onAbort);
				this.waiters.delete(settle);
				resolve(outcome);
			};
			const onAbort = () => settle({ kind: 'aborted' });
			const timer = setTimeout(() => settle({ kind: 'timeout' }), timeoutMs).unref();
			abortSignal?.addEventListener('abort', onAbort, { once: true });
			this.waiters.add(settle);
		});
	}

	stop(): void {
		this.end({ kind: 'aborted' });
	}

	private report(wait: EngineV2ExecutionWait): void {
		// Ignored after the end: events of different data-plane processes can arrive out of order.
		if (this.outcome) return;
		if (this.waiters.size === 0) {
			this.unreportedWait = wait;
			return;
		}

		for (const settle of [...this.waiters]) settle({ kind: 'waiting', wait });
	}

	private end(outcome: EngineV2WatchOutcome): void {
		if (this.outcome) return;

		this.outcome = outcome;
		this.removeListener?.();
		this.onEnd();
		for (const settle of [...this.waiters]) settle(outcome);
	}
}

/**
 * Lets control-plane code wait for the end of an engine v2 execution without
 * polling. Events are not replayed, so watch the execution before it starts.
 *
 * ```ts
 * const executionId = createExecutionIdV2();
 * const watch = await executionWatches.watch(executionId);
 * try {
 * 	await workflowRunner.run({ ...runData, engineV2ExecutionId: executionId });
 * 	const outcome = await watch.wait({ timeoutMs });
 * } finally {
 * 	watch.stop();
 * }
 * ```
 *
 * When the execution starts to wait, each pending `wait` call ends with
 * `waiting`. The caller decides if the wait is a pause. The watch continues, so
 * a later `wait` call can still see the end.
 *
 * On `timeout` or `aborted`, the caller decides what to do with the run, and
 * reads the data plane for its status.
 */
@Service()
export class EngineV2ExecutionWatches {
	/** The number of active watches of each execution. */
	private readonly watchCounts = new Map<string, number>();

	constructor(private readonly subscriptions: EngineV2LifecycleSubscriptions) {}

	/**
	 * Resolves once the subscription is active.
	 *
	 * @throws {UnexpectedError} If the lifecycle event receiver is not set.
	 * @throws {OperationalError} If the subscription fails or times out.
	 */
	async watch(executionId: string): Promise<EngineV2ExecutionWatch> {
		this.watchCounts.set(executionId, (this.watchCounts.get(executionId) ?? 0) + 1);
		const watch = new ExecutionWatch(() => this.release(executionId));
		try {
			watch.attach(await this.subscriptions.listen(executionId, (event) => watch.receive(event)));
		} catch (error) {
			watch.stop();
			throw error;
		}

		return watch;
	}

	/** True from the call to `watch` until every watch of the execution has ended. */
	isWatching(executionId: string): boolean {
		return this.watchCounts.has(executionId);
	}

	private release(executionId: string): void {
		const count = this.watchCounts.get(executionId) ?? 0;
		if (count > 1) this.watchCounts.set(executionId, count - 1);
		else this.watchCounts.delete(executionId);
	}
}
