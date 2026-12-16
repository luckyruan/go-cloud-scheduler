package report

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

//go:embed skills/*/SKILL.md
var skillFiles embed.FS

type skill struct {
	Name  string   `json:"name"`
	Steps []string `json:"allowedSteps"`
	Tool  string   `json:"tool,omitempty"`
}

const (
	metricsSkill  = "metrics"
	routingSkill  = "routing"
	analysisSkill = "analysis"
	writingSkill  = "writing"
)

var skills = []skill{
	{metricsSkill, []string{"single", "collect", "baseline"}, "read_daily_metrics"},
	{routingSkill, []string{"plan"}, ""},
	{analysisSkill, []string{"analyze"}, ""},
	{writingSkill, []string{"single", "write"}, ""},
}

type skillCall struct {
	Name      string `json:"name"`
	Action    string `json:"action,omitempty"`
	Tool      string `json:"tool,omitempty"`
	ElapsedMS int64  `json:"elapsedMs"`
}

func loadSkill(name, step string) (skill, string, error) {
	for _, item := range skills {
		if item.Name == name && slices.Contains(item.Steps, step) {
			data, err := skillFiles.ReadFile("skills/" + name + "/SKILL.md")
			return item, strings.TrimSpace(string(data)), err
		}
	}
	return skill{}, "", fmt.Errorf("skill %q is not allowed for step %q", name, step)
}

func (s *Service) choose(ctx context.Context, step, name, input string, options ...string) (skillCall, modelTrace, error) {
	item, instructions, err := loadSkill(name, step)
	if err != nil {
		return skillCall{}, modelTrace{}, err
	}
	schema := map[string]any{
		"type": "json_schema", "json_schema": map[string]any{
			"name": "report_action", "strict": true, "schema": map[string]any{
				"type": "object", "additionalProperties": false, "required": []string{"action"},
				"properties": map[string]any{
					"action": map[string]any{"type": "string", "enum": options},
				},
			},
		},
	}
	started := time.Now()
	text, trace, err := s.complete(ctx, []chatMessage{{"system", instructions}, {"user", input}}, 48, schema)
	elapsed := time.Since(started)
	if err != nil {
		s.metrics.recordModel(step, "error", trace, elapsed.Seconds())
		return skillCall{}, modelTrace{}, err
	}
	var output struct {
		Action string `json:"action"`
	}
	if err := json.Unmarshal([]byte(text), &output); err != nil || !slices.Contains(options, output.Action) {
		s.metrics.recordModel(step, "invalid_action", trace, elapsed.Seconds())
		return skillCall{}, modelTrace{}, fmt.Errorf("skill %s returned an invalid action", name)
	}
	s.metrics.recordModel(step, "ok", trace, elapsed.Seconds())
	return skillCall{item.Name, output.Action, item.Tool, elapsed.Milliseconds()}, trace, nil
}
