package model

// What the log says about the life of a turn, at the debug level: "botcore
// serve" can run thousands of turns a second, and "botcore dev" shows each. The
// engine logs them, and a frontend knows them by these texts.
const (
	LogTurnStarted = "engine: a turn started"
	LogTurnParked  = "engine: a turn waits for an answer or for its children"
	LogTurnEnded   = "engine: a turn ended"
)
