import { Component, computed, input } from '@angular/core';
import { SagaResultDto } from './claim-api.service';

type StageStatus = 'idle' | 'active' | 'done' | 'failed';

interface Stage {
  label: string;
  detail: string;
  status: StageStatus;
}

@Component({
  selector: 'app-saga-timeline',
  standalone: true,
  template: `
    <ol class="timeline">
      @for (stage of stages(); track stage.label) {
        <li class="stage" [attr.data-status]="stage.status">
          <span class="dot" aria-hidden="true"></span>
          <div class="body">
            <p class="label">{{ stage.label }}</p>
            <p class="detail">{{ stage.detail }}</p>
          </div>
        </li>
      }
    </ol>
  `,
  styles: [
    `
      .timeline {
        list-style: none;
        margin: 0;
        padding: 0;
        display: grid;
        gap: 0.65rem;
      }
      .stage {
        display: grid;
        grid-template-columns: 1rem 1fr;
        gap: 0.6rem;
        align-items: start;
      }
      .dot {
        width: 0.75rem;
        height: 0.75rem;
        margin-top: 0.2rem;
        border-radius: 50%;
        border: 2px solid #8c959f;
        background: #ffffff;
      }
      .label {
        margin: 0;
        font-size: 0.85rem;
        font-weight: 600;
        color: #1f2328;
      }
      .detail {
        margin: 0.1rem 0 0;
        font-size: 0.78rem;
        color: #57606a;
      }
      .stage[data-status='active'] .dot {
        border-color: #1f6feb;
        background: #ddf4ff;
      }
      .stage[data-status='done'] .dot {
        border-color: #1a7f37;
        background: #1a7f37;
      }
      .stage[data-status='failed'] .dot {
        border-color: #cf222e;
        background: #cf222e;
      }
      .stage[data-status='failed'] .label {
        color: #cf222e;
      }
    `
  ]
})
export class SagaTimelineComponent {
  readonly result = input<SagaResultDto | null>(null);
  readonly inFlight = input(false);

  readonly stages = computed<Stage[]>(() => {
    const result = this.result();
    if (!result) {
      return [
        {
          label: '1 · Reserve liquidity',
          detail: 'Semantic lock: available → reserved',
          status: this.inFlight() ? 'active' : 'idle'
        },
        { label: '2 · Compliance guardrail', detail: 'Amount ≤ $250,000 · 10-digit NPI', status: 'idle' },
        { label: '3 · ACH settlement', detail: 'Jittered retry + circuit breaker', status: 'idle' },
        { label: '4 · Terminal state', detail: 'Settled or compensated', status: 'idle' }
      ];
    }

    const settled = result.state === 2;
    const reason = (result.failureReason ?? '').toLowerCase();
    const guardrailFailed =
      !settled &&
      (reason.includes('npi') ||
        reason.includes('amount') ||
        reason.includes('threshold') ||
        reason.includes('compliance'));

    return [
      { label: '1 · Reserve liquidity', detail: 'Semantic lock applied', status: 'done' },
      {
        label: '2 · Compliance guardrail',
        detail: guardrailFailed ? (result.failureReason ?? 'Rejected') : 'Passed',
        status: guardrailFailed ? 'failed' : 'done'
      },
      {
        label: '3 · ACH settlement',
        detail: settled
          ? 'Accepted by clearinghouse'
          : guardrailFailed
            ? 'Not attempted'
            : (result.failureReason ?? 'Rejected'),
        status: settled ? 'done' : guardrailFailed ? 'idle' : 'failed'
      },
      {
        label: '4 · Terminal state',
        detail: settled ? 'Settled' : 'Compensated · funds released',
        status: settled ? 'done' : 'failed'
      }
    ];
  });
}
