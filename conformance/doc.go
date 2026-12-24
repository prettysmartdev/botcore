// Package conformance drives each SDK as a separate process against a real
// botcore, stops it at chosen points and compares what was stored. A behaviour
// is the same in every language if this suite passes for every language.
//
// It imports neither side. botcore, the runners and the ACP agent are programs
// that it starts; it calls the client API with the code generated from the
// schema, and reads what the API doesn't show, the journal and the refs, from
// the database. The README says how to run it, and specifies the runner that an
// SDK has to bring.
package conformance
