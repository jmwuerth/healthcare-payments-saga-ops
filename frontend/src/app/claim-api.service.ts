import { Injectable, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable } from 'rxjs';

export interface SagaResultDto {
  sagaId: string;
  claimId: string;
  amount: number;
  state: number;
  traceId: string;
  failureReason?: string | null;
  isTransient?: boolean;
}

export interface PayerBalanceDto {
  payerId: string;
  availableBalance: number;
}

export interface SettleCommand {
  claimId: string;
  payerId: string;
  providerNpi: string;
  amount: number;
  traceId: string;
}

export interface ProblemDetailsDto {
  title?: string;
  detail?: string;
  failureReason?: string | null;
  state?: number;
  isTransient?: boolean;
  sagaId?: string;
  traceId?: string;
  retryAfterSeconds?: number;
  saga?: SagaResultDto;
}

@Injectable({ providedIn: 'root' })
export class ClaimApiService {
  private readonly http = inject(HttpClient);

  settle(command: SettleCommand): Observable<SagaResultDto> {
    return this.http.post<SagaResultDto>('/api/claims/settle', command);
  }

  balance(payerId: string): Observable<PayerBalanceDto> {
    return this.http.get<PayerBalanceDto>(`/api/payers/${payerId}/balance`);
  }

  saga(sagaId: string): Observable<SagaResultDto> {
    return this.http.get<SagaResultDto>(`/api/sagas/${sagaId}`);
  }
}
