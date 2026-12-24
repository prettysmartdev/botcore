package feed

import (
	"github.com/prettysmartdev/botcore/server/internal/data/model"
)

// index finds the readers whose selector covers a thread without asking each
// of them.
type index struct {
	all     map[*reader]struct{}
	threads map[string]map[*reader]struct{}
	trees   map[string]map[*reader]struct{}
	scopes  map[string]map[*reader]struct{} // by path
}

func newIndex() index {
	return index{map[*reader]struct{}{}, map[string]map[*reader]struct{}{}, map[string]map[*reader]struct{}{}, map[string]map[*reader]struct{}{}}
}

func (x *index) len() int { return len(x.all) }

func (x *index) places(r *reader, fn func(in map[string]map[*reader]struct{}, key string)) {
	for _, p := range r.sel.Parts() {
		switch {
		case p.Thread != "":
			fn(x.threads, p.Thread)
		case p.Tree != "":
			fn(x.trees, p.Tree)
		default:
			fn(x.scopes, p.Under.Path())
		}
	}
}

func (x *index) add(r *reader) {
	x.all[r] = struct{}{}
	x.places(r, func(in map[string]map[*reader]struct{}, key string) {
		if in[key] == nil {
			in[key] = map[*reader]struct{}{}
		}
		in[key][r] = struct{}{}
	})
}

func (x *index) remove(r *reader) {
	delete(x.all, r)
	x.places(r, func(in map[string]map[*reader]struct{}, key string) {
		delete(in[key], r)
		if len(in[key]) == 0 {
			delete(in, key)
		}
	})
}

func (x *index) each(fn func(*reader)) {
	for r := range x.all {
		fn(r)
	}
}

// matching calls fn once for each reader that covers a thread.
func (x *index) matching(serial *uint64, thread, root string, scope model.Scope, fn func(*reader)) {
	*serial++
	call := func(readers map[*reader]struct{}) {
		for r := range readers {
			if r.mark != *serial {
				r.mark = *serial
				fn(r)
			}
		}
	}
	call(x.threads[thread])
	call(x.trees[root])
	if len(x.scopes) > 0 {
		for i := range scope {
			call(x.scopes[scope[:i+1].Path()])
		}
	}
}

// named are the threads and roots that selectors name.
func (x *index) named() []string {
	var out []string
	for id := range x.threads {
		out = append(out, id)
	}
	for id := range x.trees {
		if _, ok := x.threads[id]; !ok {
			out = append(out, id)
		}
	}
	return out
}

func (x *index) naming(id string, fn func(*reader)) {
	for r := range x.threads[id] {
		fn(r)
	}
	for r := range x.trees[id] {
		fn(r)
	}
}
