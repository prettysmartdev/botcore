package daemon

import "time"

// SetLimits shortens the client's patience for a test.
func (c *Client) SetLimits(call, silence time.Duration) { c.limit, c.silence = call, silence }

// Arguments is arguments, for a test.
var Arguments = arguments
