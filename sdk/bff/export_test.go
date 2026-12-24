package bff

// EndFrame is the last server-sent event of a stream that ended with an error.
func EndFrame(status int, code, message string) []byte {
	b, _ := endFrame(&refusal{status, code, message}) // strings and numbers always work
	return b
}
