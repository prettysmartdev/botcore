package runner

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// aw reads what it gets back strictly: one role, part or field that it doesn't
// know, and it takes none of it. A later aw may send more than this runner knows,
// and what is new must not be refused for that. So what is known here has to have
// the right form, and what isn't is let through when it comes, and left out where
// it would go to an aw that may be another one.

// texts takes fields that have to be strings. ok is false if one isn't.
func texts(from object, names ...string) (out object, ok bool) {
	out = object{"type": from["type"]}
	for _, name := range names {
		text, ok := from[name].(string)
		if !ok {
			return nil, false
		}
		out[name] = text
	}
	return out, true
}

// isBase64 says whether aw takes a text as the data of a blob. Go would pass over
// line breaks.
func isBase64(text string) bool {
	_, err := base64.StdEncoding.Strict().DecodeString(text)
	return err == nil && !strings.ContainsAny(text, "\r\n")
}

// errNew is for a type that this runner doesn't know.
var errNew = errors.New("its type is not known")

var errShape = errors.New("a field of it is missing, or is not what it has to be")

// readPart makes a part of a message with nothing but the fields that aw knows.
func readPart(v any) (object, error) {
	from, _ := v.(object)
	kind, ok := from["type"].(string)
	if !ok {
		return nil, errors.New("it is not an object with a type")
	}
	var out object
	switch kind {
	case "tool-call":
		out, ok = texts(from, "id", "name", "arguments")
	case "redacted-thinking":
		out, ok = texts(from, "data")
	case "thinking":
		signature := from["signature"]
		if _, isText := signature.(string); !isText && signature != nil {
			return nil, errShape
		}
		if out, ok = texts(from, "text"); ok {
			out["signature"] = signature
		}
	case "tool-result":
		return readResult(from)
	default:
		return readContent(v)
	}
	if !ok {
		return nil, errShape
	}
	return out, nil
}

// readContent does the same for a part of a tool's result.
func readContent(v any) (object, error) {
	from, _ := v.(object)
	kind, ok := from["type"].(string)
	if !ok {
		return nil, errors.New("it is not an object with a type")
	}
	var out object
	switch kind {
	case "text":
		out, ok = texts(from, "text")
	case "custom":
		out, ok = texts(from, "custom-type", "data")
	case "blob":
		if out, ok = texts(from, "mime", "data"); ok {
			ok = isBase64(out["data"].(string))
		}
	default:
		return nil, errNew
	}
	if !ok {
		return nil, errShape
	}
	return out, nil
}

// readResult makes a part of a tool's result, or of the output of a tool call,
// which has the same fields. What can't be read in its content is replaced.
func readResult(from object) (object, error) {
	id, hasID := from["call-id"].(string)
	failed, hasError := from["is-error"].(bool)
	content, hasContent := from["content"].([]any)
	if !hasID || !hasError || !hasContent {
		return nil, errShape
	}
	out := object{"type": "tool-result", "call-id": id, "is-error": failed}
	parts := make([]any, len(content))
	for i, v := range content {
		part, err := readContent(v)
		if err != nil {
			part = textPart(unread)
		}
		parts[i] = part
	}
	out["content"] = parts
	if status, ok := from["status"].(string); ok {
		out["status"] = status
	}
	if ext, ok := readExt(from["ext"]); ok && ext != nil {
		out["ext"] = ext
	}
	return out, nil
}

// readExt reads a list of pairs of strings.
func readExt(v any) (ext []any, ok bool) {
	if v == nil {
		return nil, true
	}
	ext, ok = v.([]any)
	return ext, ok && !slices.ContainsFunc(ext, func(v any) bool {
		pair, _ := v.([]any)
		return len(pair) != 2 || slices.ContainsFunc(pair, func(v any) bool { _, ok := v.(string); return !ok })
	})
}

// roles are those of a message, with whether it can have calls of tools, and their
// results.
var roles = map[string]struct{ calls, results bool }{
	"user": {}, "assistant": {calls: true}, "tool": {results: true},
}

// readMessage makes a message with nothing but what aw knows. A text is in the
// place of each part that can't be read.
func readMessage(from object) object {
	parts, isList := from["parts"].([]any)
	role, _ := from["role"].(string)
	may, isRole := roles[role]
	if !isList || !isRole {
		return object{"role": "user", "parts": []any{textPart(unread)}}
	}
	out := make([]any, len(parts))
	for i, v := range parts {
		part, err := readPart(v)
		if from, _ := v.(object); may.results && from["type"] == "tool-result" && err != nil {
			// The model still hears of the call, and that is all that is known.
			if id, ok := from["call-id"].(string); ok {
				part, err = failedResult(id, cutOff), nil
			}
		}
		if err != nil || part["type"] == "tool-call" && !may.calls || part["type"] == "tool-result" && !may.results {
			part = textPart(unread)
		}
		out[i] = part
	}
	return object{"role": role, "parts": out}
}

// pair gives each call of a tool its result, in the messages that follow it at
// once. A result without its call goes, and a call without its result gets one
// that says that it was cut off.
func pair(messages []object) []object {
	out := make([]object, 0, len(messages))
	for i := 0; i < len(messages); {
		m := messages[i]
		var open []string
		if m["role"] != "tool" {
			out = append(out, m)
			i++
			for _, p := range partsOf(m) {
				if part, _ := p.(object); part["type"] == "tool-call" {
					id, _ := part["id"].(string)
					open = append(open, id)
				}
			}
		}
		first := len(out)
		for ; i < len(messages) && messages[i]["role"] == "tool"; i++ {
			// Model providers want the results before anything else.
			var results, others []any
			for _, p := range partsOf(messages[i]) {
				part, _ := p.(object)
				if part["type"] != "tool-result" {
					others = append(others, p)
					continue
				}
				id, _ := part["call-id"].(string)
				if at := slices.Index(open, id); at >= 0 {
					open = slices.Delete(open, at, at+1)
					results = append(results, p)
				}
			}
			if parts := append(results, others...); len(parts) > 0 {
				out = append(out, object{"role": "tool", "parts": parts})
			}
		}
		if len(open) == 0 {
			continue
		}
		if len(out) == first {
			out = append(out, object{"role": "tool"})
		}
		var parts []any
		for _, id := range open {
			parts = append(parts, failedResult(id, cutOff))
		}
		out[first]["parts"] = append(parts, partsOf(out[first])...)
	}
	return out
}

// checkResult says why an output isn't that of a tool call, or nil.
func checkResult(raw json.RawMessage) error {
	from, err := decodeObject(string(raw))
	if err != nil {
		return err
	}
	if _, err := readResult(from); err != nil {
		return errors.New("it has no `call-id`, `content` or `is-error` of the right kind")
	}
	for i, v := range from["content"].([]any) {
		if _, err := readContent(v); err != nil && !errors.Is(err, errNew) {
			return fmt.Errorf("part %d of its content cannot be read: %w", i+1, err)
		}
	}
	if _, ok := from["status"].(string); !ok && from["status"] != nil {
		return errors.New("its `status` is not a text")
	}
	if _, ok := readExt(from["ext"]); !ok {
		return errors.New("its `ext` is not made of pairs of texts")
	}
	return nil
}

// checkEvents says why an output isn't that of a model call, or nil.
func checkEvents(v any) error {
	list, ok := v.([]any)
	if !ok {
		return errors.New("it is not a list of events")
	}
	stopped := false
	for i, v := range list {
		event, _ := v.(object)
		if err := checkEvent(event); err != nil {
			return fmt.Errorf("event %d of it cannot be read: %w", i+1, err)
		}
		stopped = stopped || event["type"] == "stop"
	}
	if !stopped {
		return errors.New("it has no `stop` event, so it is not a whole answer")
	}
	return nil
}

func checkEvent(event object) error {
	kind, ok := event["type"].(string)
	if !ok {
		return errors.New("it is not an object with a type")
	}
	switch kind {
	case "text-delta", "thinking-delta":
		_, ok = texts(event, "text")
	case "thinking-signature":
		_, ok = texts(event, "signature")
	case "tool-call", "redacted-thinking", "custom":
		_, err := readPart(event)
		return err
	case "usage":
		ok = isCount(event["input-tokens"]) && isCount(event["output-tokens"])
		for _, name := range []string{"cache-read-tokens", "cache-write-tokens", "reasoning-tokens"} {
			ok = ok && (event[name] == nil || isCount(event[name]))
		}
		if _, isText := event["model"].(string); !isText && event["model"] != nil {
			ok = false
		}
		if cost, isNumber := event["cost-usd"].(json.Number); isNumber {
			f, err := cost.Float64()
			ok = ok && err == nil && !math.IsInf(f, 0)
		} else if event["cost-usd"] != nil {
			ok = false
		}
		_, pairs := readExt(event["ext"])
		ok = ok && pairs
	case "stop":
		switch reason := event["reason"].(type) {
		case string:
		case object:
			_, ok = reason["other"].(string)
		default:
			ok = false
		}
	}
	if !ok {
		return errShape
	}
	return nil
}

func isCount(v any) bool {
	n, ok := v.(json.Number)
	if !ok {
		return false
	}
	_, err := strconv.ParseUint(n.String(), 10, 64)
	return err == nil
}
