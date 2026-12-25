package daemon

// The shapes of awman's API, as far as the runner uses them.

type wireStatus struct {
	Version      string   `json:"version"`
	Capabilities []string `json:"capabilities"`
	// MaxJobs is what the whole daemon runs at once, and the worker feature has
	// its own limit below it. A command needs room under both.
	MaxJobs  int `json:"max_concurrent_jobs"`
	Features map[string]struct {
		MaxJobs *int `json:"max_concurrent_jobs"`
	} `json:"features"`
}

func (w wireStatus) status() Status {
	s := Status{Version: w.Version, Capabilities: w.Capabilities, MaxJobs: w.MaxJobs}
	if m := w.Features["worker"].MaxJobs; m != nil && (s.MaxJobs <= 0 || *m < s.MaxJobs) {
		s.MaxJobs = *m
	}
	return s
}

// page is a page of a list.
type page[T any] struct {
	Items []T    `json:"items"`
	Next  string `json:"next_cursor"`
}

type wireNewSession struct {
	Type   string            `json:"session_type"`
	Repo   string            `json:"repo_url"`
	Branch string            `json:"branch,omitempty"`
	Base   string            `json:"base_ref,omitempty"`
	Push   bool              `json:"push"`
	Labels map[string]string `json:"labels,omitempty"`
}

type wireSession struct {
	ID         string `json:"id"`
	SessionID  string `json:"session_id"`
	Status     string `json:"status"`
	Setup      string `json:"setup_status"`
	SetupError *struct {
		Message string `json:"message"`
	} `json:"setup_error"`
	Labels map[string]string `json:"labels"`
}

func (w wireSession) session() Session {
	s := Session{
		ID: or(w.ID, w.SessionID), Closing: w.Status == "closing" || w.Status == "closed",
		Setup: w.Setup, Labels: w.Labels,
	}
	if w.SetupError != nil {
		s.SetupError = w.SetupError.Message
	}
	return s
}

type wireNewCommand struct {
	Session    string            `json:"session_id"`
	Subcommand string            `json:"subcommand"`
	Args       []string          `json:"args"`
	Labels     map[string]string `json:"labels,omitempty"`
}

type wireCommand struct {
	ID        string            `json:"id"`
	CommandID string            `json:"command_id"`
	Session   string            `json:"session_id"`
	Status    string            `json:"status"`
	Attempt   int               `json:"attempt"`
	Labels    map[string]string `json:"labels"`
	Result    *wireResult       `json:"result"`
}

type wireResult struct {
	Automation *struct {
		Conversation string `json:"native_session_id"`
		Cleanup      string `json:"cleanup_status"`
	} `json:"automation"`
	Failure *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"failure"`
	Error   string `json:"error"`
	Message string `json:"final_message"`
	// Pushed is null if there was nothing to push or the push failed, and not
	// there at all if none was tried.
	Pushed *struct {
		SHA string `json:"sha"`
	} `json:"pushed"`
}

func (w wireCommand) command() Command {
	c := Command{ID: or(w.ID, w.CommandID), Session: w.Session, Status: w.Status, Attempt: max(w.Attempt, 1), Labels: w.Labels}
	if c.Status == "pending" {
		// The older name.
		c.Status = Queued
	}
	if c.Ended() {
		c.Result = w.Result.result()
	}
	return c
}

func (w *wireResult) result() *Result {
	r := &Result{Sandbox: SandboxLeft}
	if w == nil {
		return r
	}
	r.Message = w.Message
	r.FailureMessage = w.Error
	if f := w.Failure; f != nil {
		r.FailureCode, r.FailureMessage = f.Code, or(f.Message, w.Error)
	}
	if p := w.Pushed; p != nil && p.SHA != "" {
		// The commit that git left in the clone, git.head_sha, is not proof of
		// anything on the remote.
		r.Pushed, r.Commit = true, p.SHA
	}
	if a := w.Automation; a != nil {
		r.Conversation = a.Conversation
		// Only this value says that awman saw the sandbox go. The others are
		// pending and failed.
		if a.Cleanup == "complete" {
			r.Sandbox = SandboxGone
		}
	}
	return r
}

func or(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
