package report

import "github.com/prometheus/client_golang/prometheus"

type reportMetrics struct {
	registry    *prometheus.Registry
	stepTime    *prometheus.HistogramVec
	modelTime   *prometheus.HistogramVec
	modelCalls  *prometheus.CounterVec
	modelTokens *prometheus.CounterVec
	resumptions *prometheus.CounterVec
}

func newReportMetrics() *reportMetrics {
	m := &reportMetrics{
		registry: prometheus.NewRegistry(),
		stepTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "report_step_duration_seconds", Help: "Time from step enqueue to final scheduler outcome.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 120, 300},
		}, []string{"mode", "step", "outcome"}),
		modelTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "report_model_duration_seconds", Help: "Time spent waiting for a model request through the Go gateway.",
			Buckets: []float64{.05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 120},
		}, []string{"mode", "step"}),
		modelCalls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "report_model_calls_total", Help: "Model requests by response and availability of Token usage.",
		}, []string{"mode", "step", "outcome", "usage"}),
		modelTokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "report_model_tokens_total", Help: "Gateway-reported Tokens. Prompt, completion and total are separate counters.",
		}, []string{"mode", "step", "kind"}),
		resumptions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "report_resumptions_total", Help: "Successful manual retry requests on failed or expired reports.",
		}, []string{"from"}),
	}
	m.registry.MustRegister(m.stepTime, m.modelTime, m.modelCalls, m.modelTokens, m.resumptions)
	return m
}

func stepMode(step string) string {
	if step == "single" {
		return "single"
	}
	return "orchestrated"
}

func (m *reportMetrics) recordModel(step, outcome string, trace modelTrace, duration float64) {
	mode := stepMode(step)
	labels := map[string]*int{"prompt": trace.PromptTokens, "completion": trace.CompletionTokens, "total": trace.TotalTokens}
	usage := "missing"
	for kind, count := range labels {
		if count != nil && *count >= 0 {
			m.modelTokens.WithLabelValues(mode, step, kind).Add(float64(*count))
		}
	}
	if trace.PromptTokens != nil && *trace.PromptTokens >= 0 &&
		trace.CompletionTokens != nil && *trace.CompletionTokens >= 0 {
		usage = "split"
	} else if trace.TotalTokens != nil && *trace.TotalTokens >= 0 {
		usage = "total_only"
	}
	m.modelCalls.WithLabelValues(mode, step, outcome, usage).Inc()
	m.modelTime.WithLabelValues(mode, step).Observe(duration)
}
