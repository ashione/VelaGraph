package native

import (
	"math"
	"unicode/utf8"
)

// Native admission charges worst-case encoding costs. A transport with an
// exact wire limit can instead reject only inputs already too large to fit.
type estimate struct {
	remaining uint64
	minimum   bool
}

func (e *estimate) add(n uint64) error {
	if n > e.remaining {
		return &Error{Code: CodeLimit, Message: "request wire estimate exceeds ceiling"}
	}
	e.remaining -= n
	return nil
}

func (e *estimate) overhead(worst, minimum uint64) error {
	if e.minimum {
		return e.add(minimum)
	}
	return e.add(worst)
}

func checkUTF8(s string) error {
	if !utf8.ValidString(s) {
		return &Error{Code: CodeInvalidArgument, Message: "native strings must be UTF-8"}
	}
	return nil
}

func checkString(s string) error {
	if err := checkUTF8(s); err != nil {
		return err
	}
	if len(s) > MaxInputBytes/6 {
		return &Error{Code: CodeLimit, Message: "native string exceeds wire estimate"}
	}
	return nil
}
func (e *estimate) text(s string) error {
	if e.minimum {
		// Raw UTF-8 bytes and quotes always survive or expand in JSON.
		if err := e.add(uint64(len(s)) + 2); err != nil {
			return err
		}
		return checkUTF8(s)
	}
	if err := checkString(s); err != nil {
		return err
	}
	return e.add(uint64(len(s))*6 + 3)
}
func (e *estimate) props(p map[string]Value) error {
	for k, v := range p {
		// At least a colon and the shortest encoded scalar ("Null").
		if err := e.overhead(96, 7); err != nil {
			return err
		}
		if err := e.text(k); err != nil {
			return err
		}
		if v.kind == "Text" {
			if err := e.text(v.text); err != nil {
				return err
			}
		}
		if v.kind == "Real" && (math.IsNaN(v.real) || math.IsInf(v.real, 0)) {
			return &Error{Code: CodeInvalidArgument, Message: "non-finite native Real"}
		}
	}
	return nil
}
func (e *estimate) vertex(v Vertex) error {
	if err := e.overhead(128, 2); err != nil {
		return err
	}
	for _, label := range v.Labels {
		if err := e.text(label); err != nil {
			return err
		}
	}
	return e.props(v.Properties)
}
func (e *estimate) edge(v Edge) error {
	if err := e.overhead(160, 2); err != nil {
		return err
	}
	if err := e.text(v.Label); err != nil {
		return err
	}
	return e.props(v.Properties)
}
func checkMemory(o MemoryOptions) error {
	if o.Mode != "" && o.Mode != "cow" && o.Mode != "locked" {
		return &Error{Code: CodeInvalidArgument, Message: "unknown memory mode"}
	}
	if len(o.Vertices)+len(o.Edges) > 1_000_000 || len(o.Metadata) > 65536 {
		return &Error{Code: CodeLimit, Message: "memory load ceiling"}
	}
	e := estimate{remaining: MaxInputBytes - 1024}
	if err := e.text(o.Identity); err != nil {
		return err
	}
	if err := e.text(o.RestorePath); err != nil {
		return err
	}
	if err := e.add(uint64(len(o.Metadata)) * 4); err != nil {
		return err
	}
	for _, v := range o.Vertices {
		if err := e.vertex(v); err != nil {
			return err
		}
	}
	for _, v := range o.Edges {
		if err := e.edge(v); err != nil {
			return err
		}
	}
	return nil
}
func checkBatch(b WriteBatch) error {
	if len(b.Mutations) > 10_000 || len(b.Metadata) > 65536 {
		return &Error{Code: CodeLimit, Message: "mutation batch ceiling"}
	}
	e := estimate{remaining: MaxInputBytes - 512}
	if err := e.add(uint64(len(b.Metadata)) * 4); err != nil {
		return err
	}
	return e.mutations(b.Mutations)
}

// CheckJSONInput validates UTF-8 and finite reals before JSON encoding and
// rejects oversized batches using a lower bound on their wire size. Callers
// must still check Marshal errors and the actual encoded length against
// maxBytes. This does not validate mutation semantics.
func (b WriteBatch) CheckJSONInput(maxBytes int) error {
	if maxBytes < len(b.Metadata) {
		return &Error{Code: CodeLimit, Message: "request wire estimate exceeds ceiling"}
	}
	e := estimate{remaining: uint64(maxBytes - len(b.Metadata)), minimum: true}
	return e.mutations(b.Mutations)
}

func (e *estimate) mutations(mutations []Mutation) error {
	for _, m := range mutations {
		// Count the object braces and "op": separately from the operation.
		if err := e.overhead(192, 7); err != nil {
			return err
		}
		if e.minimum {
			if err := e.text(m.Op); err != nil {
				return err
			}
		}
		if m.Vertex != nil {
			if err := e.vertex(*m.Vertex); err != nil {
				return err
			}
		}
		if m.Edge != nil {
			if err := e.edge(*m.Edge); err != nil {
				return err
			}
		}
	}
	return nil
}
func checkQueries(qs []Query) error {
	if len(qs) == 0 || len(qs) > MaxQueries {
		return &Error{Code: CodeLimit, Message: "query batch must contain 1..64 queries"}
	}
	e := estimate{remaining: MaxInputBytes - 1024}
	for _, q := range qs {
		if (q.Prepared != nil && q.Text != "") || (q.Prepared == nil && q.Text == "") {
			return &Error{Code: CodeInvalidArgument, Message: "select query text or prepared plan"}
		}
		if len(q.Text) > 16*1024 || len(q.StartIDs) > 64 || len(q.Values) > 64 {
			return &Error{Code: CodeLimit, Message: "query binding ceiling"}
		}
		if err := e.add(512 + uint64(len(q.StartIDs))*24 + uint64(len(q.Values))*96); err != nil {
			return err
		}
		if err := e.text(q.Text); err != nil {
			return err
		}
		for _, v := range q.Values {
			if v.kind == "Text" {
				if err := e.text(v.text); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
