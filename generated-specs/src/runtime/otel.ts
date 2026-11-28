// OpenTelemetry export of the running service. With OTEL_EXPORTER_OTLP_ENDPOINT set, spans go over OTLP/HTTP to
// that collector (service.name from OTEL_SERVICE_NAME); without it nothing is exported and nothing connects.
import { metrics } from '@opentelemetry/api';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { OTLPMetricExporter } from '@opentelemetry/exporter-metrics-otlp-http';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { MeterProvider, PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics';
import { BatchSpanProcessor } from '@opentelemetry/sdk-trace-base';
import { NodeTracerProvider } from '@opentelemetry/sdk-trace-node';

let provider: NodeTracerProvider | undefined;
let meters: MeterProvider | undefined;

export function startTelemetry(serviceName = "cli-adversarial-security-harness"): boolean {
  if (provider || !process.env.OTEL_EXPORTER_OTLP_ENDPOINT) return false;
  const resource = resourceFromAttributes({ 'service.name': process.env.OTEL_SERVICE_NAME || serviceName });
  provider = new NodeTracerProvider({ resource, spanProcessors: [new BatchSpanProcessor(new OTLPTraceExporter())] });
  provider.register({ propagator: new W3CTraceContextPropagator() });
  // The RED metrics of the commands (ghk.commands, ghk.command.duration), every OTEL_METRIC_EXPORT_INTERVAL ms (60 s).
  meters = new MeterProvider({ resource, readers: [new PeriodicExportingMetricReader({ exporter: new OTLPMetricExporter(), exportIntervalMillis: Number(process.env.OTEL_METRIC_EXPORT_INTERVAL ?? 60000) })] });
  metrics.setGlobalMeterProvider(meters);
  return true;
}

/** Flushes the pending spans and metrics (call on shutdown). */
export async function stopTelemetry(): Promise<void> {
  await Promise.allSettled([provider?.shutdown(), meters?.shutdown()]);
  provider = undefined;
  meters = undefined;
}
