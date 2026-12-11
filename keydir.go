package gocask

type entry struct {
	fileID	uint32
	offset	int64
	size	uint32
	timestamp	uint64
}

type keydir struct {
	m map[string]entry
}

func newKeydir() *keydir {return &keydir{m: make(map[string]entry)}}

func (kd *keydir) get(key []byte) (entry, bool) {
	e, ok := kd.m[string(key)]
	return e, ok
}

func (kd *keydir) put(key []byte, e entry) { kd.m[string(key)] = e } // string() copies the key

func (kd *keydir) delete(key []byte) { delete(kd.m, string(key)) }

func (kd *keydir) len() int { return len(kd.m) }