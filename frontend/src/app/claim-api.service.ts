import { Injectable, inject } from '@angular/core';
import { HttpClient, HttpHeaders } from '@angular/common/http';
import { Observable } from 'rxjs';

export interface SagaResultDto {
  tenantId?: string;
  sagaId: string;
  claimId: string;
  amount: number;
  state: number;
  traceId: string;
  failureReason?: string | null;
  isTransient?: boolean;
}

export interface PayerBalanceDto {
  tenantId?: string;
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
  tenantId?: string;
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
  private readonly tenantHeaders = new HttpHeaders({
    'X-Tenant-Id': localStorage.getItem('tenantId') ?? '11111111-1111-1111-1111-111111111111',
  });

  settle(command: SettleCommand): Observable<SagaResultDto> {
    return this.http.post<SagaResultDto>('/api/claims/settle', command, { headers: this.tenantHeaders });
  }

  balance(payerId: string): Observable<PayerBalanceDto> {
    return this.http.get<PayerBalanceDto>(`/api/payers/${payerId}/balance`, { headers: this.tenantHeaders });
  }

  saga(sagaId: string): Observable<SagaResultDto> {
    return this.http.get<SagaResultDto>(`/api/sagas/${sagaId}`, { headers: this.tenantHeaders });
  }
}
