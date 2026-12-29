// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"strings"

	"f2ref/internal/shared"
)

// tally accumulates the token events of one response: the content of a non-streaming answer and usage.
type tally struct {
	text       strings.Builder
	completion int
}

func (t *tally) add(ev shared.Event) {
	t.text.WriteString(ev.Text)
	t.completion++
}

// usage returns the three numbers of a usage object for the response to job: prompt_tokens (the length of encode_chat(messages),
// the template included), completion_tokens (the token events, held-back, EOS and stop-completing tokens included) and their sum.
// The non-streaming body and the usage event of a stream both come from here.
func (t *tally) usage(job *shared.Job) (prompt, completion, total int) {
	prompt = len(job.Prompt)
	completion = t.completion
	return prompt, completion, prompt + completion
}
