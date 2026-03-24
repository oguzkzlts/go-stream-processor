package telemetry

import (
	"context"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.17.0"
	"go.opentelemetry.io/otel/trace"
)

var Tracer trace.Tracer

// InitTracer initializes the OpenTelemetry stack
func InitTracer() (*sdktrace.TracerProvider, error) {
	exporter, err := stdouttrace.New(stdouttrace.WithPrettyPrint())
	if err != nil {
		return nil, err
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceNameKey.String("xtreamserver"),
		)),
	)

	otel.SetTracerProvider(tp)
	Tracer = otel.Tracer("xtreamserver-pipeline")
	return tp, nil
}

// ShutdownTracer handles the clean closure of the tracing SDK.
func ShutdownTracer(tp *sdktrace.TracerProvider, ctx context.Context) error {
	return tp.Shutdown(ctx)
}
