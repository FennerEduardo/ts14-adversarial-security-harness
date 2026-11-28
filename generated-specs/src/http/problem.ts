/* Error responses (gherkin-ai.config.json api.errors = "legacy").
   problem: RFC 9457, application/problem+json: { type, title, status, detail, instance, code, traceId?, errors? }
   legacy: application/json: { detail, errors? } */

export const ERROR_STYLE = "legacy" as 'problem' | 'legacy';
export const PROBLEM_CONTENT_TYPE = 'application/problem+json';
const TYPE_BASE = "";
const TITLES: Record<number, string> = {"400":"Bad Request","401":"Unauthorized","403":"Forbidden","404":"Not Found","409":"Conflict","412":"Precondition Failed","422":"Unprocessable Content","428":"Precondition Required","429":"Too Many Requests","500":"Internal Server Error","502":"Bad Gateway","503":"Service Unavailable","504":"Gateway Timeout"};
const DEFAULT_CODES: Record<number, string> = {"400":"BAD_REQUEST","401":"UNAUTHENTICATED","403":"FORBIDDEN","404":"NOT_FOUND","409":"CONFLICT","422":"DOMAIN_RULE","429":"RATE_LIMITED","500":"INTERNAL","502":"UPSTREAM_ERROR","503":"UNAVAILABLE","504":"UPSTREAM_TIMEOUT"};

export interface ErrorOptions {
  /** Stable code (VALIDATION, DOMAIN_RULE, NOT_FOUND, ...); by default the one of the status. */
  code?: string;
  /** The request path. */
  instance?: string;
  /** The request's W3C traceparent: its trace id becomes traceId. */
  traceparent?: string;
  /** Field errors of a 422: [{ field, rule, message }]. */
  errors?: unknown;
}

/** Content type and body of an error response in the service's style. */
export function errorResponse(status: number, detail: string, options: ErrorOptions = {}): { contentType: string; body: Record<string, unknown> } {
  if (ERROR_STYLE === 'legacy') return { contentType: 'application/json', body: { detail, ...(options.errors ? { errors: options.errors } : {}) } };
  const code = options.code ?? DEFAULT_CODES[status] ?? (status >= 500 ? 'INTERNAL' : 'BAD_REQUEST');
  const traceId = /^[\da-f]{2}-([\da-f]{32})-[\da-f]{16}-[\da-f]{2}$/i.exec(options.traceparent ?? '')?.[1];
  return {
    contentType: PROBLEM_CONTENT_TYPE,
    body: {
      type: TYPE_BASE ? `${TYPE_BASE}/${code.toLowerCase().replace(/_/g, '-')}` : 'about:blank',
      title: TITLES[status] ?? 'Error',
      status,
      detail,
      ...(options.instance ? { instance: options.instance } : {}),
      code,
      ...(traceId ? { traceId } : {}),
      ...(options.errors ? { errors: options.errors } : {})
    }
  };
}
