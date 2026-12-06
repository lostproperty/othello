package filter

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/lostproperty/othello/internal/config"
	"github.com/lostproperty/othello/pkg/controlapi"
)

// Matcher evaluates a compiled filter rule against a normalized AIEvent.
type Matcher struct {
	root *node
}

type node struct {
	all   []*node
	any   []*node
	not   *node
	field string
	op    string
	val   any
	re    *regexp.Regexp
	set   map[string]bool
	num   float64
	isNum bool
}

// Compile compiles a declarative FilterRule tree into a fast Matcher.
// A nil rule compiles to a pass-all Matcher.
func Compile(rule *config.FilterRule) (*Matcher, error) {
	if rule == nil {
		return &Matcher{}, nil
	}
	n, err := compileNode(rule)
	if err != nil {
		return nil, err
	}
	return &Matcher{root: n}, nil
}

func compileNode(r *config.FilterRule) (*node, error) {
	n := &node{
		field: r.Field,
		op:    r.Op,
		val:   r.Value,
	}
	for i := range r.All {
		child, err := compileNode(&r.All[i])
		if err != nil {
			return nil, err
		}
		n.all = append(n.all, child)
	}
	for i := range r.Any {
		child, err := compileNode(&r.Any[i])
		if err != nil {
			return nil, err
		}
		n.any = append(n.any, child)
	}
	if r.Not != nil {
		child, err := compileNode(r.Not)
		if err != nil {
			return nil, err
		}
		n.not = child
	}
	if n.op == "regex" {
		s, ok := n.val.(string)
		if !ok {
			return nil, fmt.Errorf("regex value must be string")
		}
		re, err := regexp.Compile(s)
		if err != nil {
			return nil, fmt.Errorf("compile regex %q: %w", s, err)
		}
		n.re = re
	}
	if n.op == "in" || n.op == "not_in" {
		n.set = make(map[string]bool)
		switch list := n.val.(type) {
		case []any:
			for _, item := range list {
				n.set[stringify(item)] = true
			}
		case []string:
			for _, item := range list {
				n.set[item] = true
			}
		default:
			n.set[stringify(n.val)] = true
		}
	}
	if f, ok := toFloat(n.val); ok {
		n.num = f
		n.isNum = true
	}
	return n, nil
}

// Match returns true if ev satisfies the compiled filter rule.
func (m *Matcher) Match(ev *controlapi.AIEvent) bool {
	if m == nil || m.root == nil {
		return true
	}
	return evalNode(m.root, ev)
}

func evalNode(n *node, ev *controlapi.AIEvent) bool {
	if len(n.all) > 0 {
		for _, c := range n.all {
			if !evalNode(c, ev) {
				return false
			}
		}
		return true
	}
	if len(n.any) > 0 {
		for _, c := range n.any {
			if evalNode(c, ev) {
				return true
			}
		}
		return false
	}
	if n.not != nil {
		return !evalNode(n.not, ev)
	}

	val, exists := resolveField(ev, n.field)
	switch n.op {
	case "exists":
		return exists
	case "not_exists":
		return !exists
	}
	if !exists {
		return n.op == "neq" || n.op == "not_in" || n.op == "not_contains"
	}

	strVal := stringify(val)
	targetStr := stringify(n.val)

	switch n.op {
	case "eq":
		if f, ok := toFloat(val); ok && n.isNum {
			return f == n.num
		}
		return strVal == targetStr
	case "neq":
		if f, ok := toFloat(val); ok && n.isNum {
			return f != n.num
		}
		return strVal != targetStr
	case "in":
		return n.set[strVal]
	case "not_in":
		return !n.set[strVal]
	case "contains":
		return strings.Contains(strVal, targetStr)
	case "not_contains":
		return !strings.Contains(strVal, targetStr)
	case "prefix":
		return strings.HasPrefix(strVal, targetStr)
	case "suffix":
		return strings.HasSuffix(strVal, targetStr)
	case "regex":
		return n.re != nil && n.re.MatchString(strVal)
	case "gt", "gte", "lt", "lte":
		return compareOrdered(n.field, val, n.val, n.num, n.isNum, n.op)
	default:
		return false
	}
}

func compareOrdered(field string, actual any, target any, targetNum float64, targetIsNum bool, op string) bool {
	if field == "log.severity" || field == "ai.severity" {
		a, okA := severityRank(stringify(actual))
		b, okB := severityRank(stringify(target))
		if okA && okB {
			return cmpFloat(float64(a), float64(b), op)
		}
	}
	aNum, okA := toFloat(actual)
	if !okA || !targetIsNum {
		return false
	}
	return cmpFloat(aNum, targetNum, op)
}

func cmpFloat(a, b float64, op string) bool {
	switch op {
	case "gt":
		return a > b
	case "gte":
		return a >= b
	case "lt":
		return a < b
	case "lte":
		return a <= b
	default:
		return false
	}
}

func severityRank(s string) (int, bool) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "TRACE":
		return 1, true
	case "DEBUG":
		return 2, true
	case "INFO":
		return 3, true
	case "WARN", "WARNING":
		return 4, true
	case "ERROR":
		return 5, true
	case "FATAL", "CRITICAL":
		return 6, true
	default:
		return 0, false
	}
}

func resolveField(ev *controlapi.AIEvent, field string) (any, bool) {
	if ev == nil {
		return nil, false
	}
	switch field {
	case "ai.source":
		return string(ev.Source), ev.Source != ""
	case "ai.signal":
		return string(ev.Signal), ev.Signal != ""
	case "ai.event_type":
		return string(ev.EventType), ev.EventType != ""
	case "ai.name", "span.name":
		return ev.Name, ev.Name != ""
	case "ai.provider":
		return ev.Provider, ev.Provider != ""
	case "ai.model":
		return ev.Model, ev.Model != ""
	case "ai.agent.name":
		return ev.AgentName, ev.AgentName != ""
	case "ai.tool.name":
		return ev.ToolName, ev.ToolName != ""
	case "ai.skill.name":
		return ev.SkillName, ev.SkillName != ""
	case "ai.mcp.server":
		return ev.MCPServer, ev.MCPServer != ""
	case "ai.decision":
		return ev.Decision, ev.Decision != ""
	case "ai.decision_source":
		return ev.DecisionSrc, ev.DecisionSrc != ""
	case "ai.success":
		if ev.Success == nil {
			return nil, false
		}
		return *ev.Success, true
	case "ai.session_id":
		return ev.SessionID, ev.SessionID != ""
	case "ai.user":
		return ev.User, ev.User != ""
	case "ai.error":
		return ev.ErrorMessage, ev.ErrorMessage != ""
	case "ai.prompt":
		return ev.Prompt, ev.Prompt != ""
	case "ai.duration_ms", "span.duration_ms":
		return ev.DurationMs, ev.DurationMs > 0
	case "ai.cost_usd":
		return ev.CostUSD, ev.CostUSD > 0
	case "ai.severity", "log.severity":
		return ev.Severity, ev.Severity != ""
	case "ai.metric.name", "metric.name":
		return ev.MetricName, ev.MetricName != ""
	case "ai.metric.value":
		if ev.MetricValue == nil {
			return nil, false
		}
		return *ev.MetricValue, true
	case "ai.tokens.input":
		if ev.Tokens == nil {
			return nil, false
		}
		return ev.Tokens.Input, true
	case "ai.tokens.output":
		if ev.Tokens == nil {
			return nil, false
		}
		return ev.Tokens.Output, true
	case "ai.tokens.cache_read":
		if ev.Tokens == nil {
			return nil, false
		}
		return ev.Tokens.CacheRead, true
	case "ai.tokens.cache_creation":
		if ev.Tokens == nil {
			return nil, false
		}
		return ev.Tokens.CacheCreation, true
	case "ai.tokens.total":
		if ev.Tokens == nil {
			return nil, false
		}
		return ev.Tokens.Total, true
	}

	if strings.HasPrefix(field, "resource.") {
		key := strings.TrimPrefix(field, "resource.")
		if ev.Resource == nil {
			return nil, false
		}
		v, ok := ev.Resource[key]
		return v, ok && v != nil
	}
	if strings.HasPrefix(field, "attr.") {
		key := strings.TrimPrefix(field, "attr.")
		if ev.Attributes == nil {
			return nil, false
		}
		v, ok := ev.Attributes[key]
		return v, ok && v != nil
	}
	// Fallback: check direct attribute lookup if user omits "attr." prefix.
	if ev.Attributes != nil {
		if v, ok := ev.Attributes[field]; ok && v != nil {
			return v, true
		}
	}
	return nil, false
}

func stringify(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		return fmt.Sprintf("%v", x)
	}
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case uint64:
		return float64(x), true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	default:
		return 0, false
	}
}
