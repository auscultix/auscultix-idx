package segment

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

// WAL record bodies. Version 1 is binary; bodies written by earlier builds are JSON objects
// (first byte '{') and are still decoded.
const walBinary = 0x01

// AppendWALBody appends the binary WAL body of doc to buf.
func AppendWALBody(buf []byte, doc Document) []byte {
	buf = append(buf, walBinary)
	buf = binary.AppendUvarint(buf, doc.ID)
	buf = binary.AppendUvarint(buf, uint64(len(doc.Key)))
	buf = append(buf, doc.Key...)
	if doc.Fields == nil {
		buf = append(buf, 0)
	} else {
		buf = binary.AppendUvarint(buf, uint64(len(doc.Fields))+1)
		for k, v := range doc.Fields {
			buf = binary.AppendUvarint(buf, uint64(len(k)))
			buf = append(buf, k...)
			buf = binary.AppendUvarint(buf, uint64(len(v)))
			buf = append(buf, v...)
		}
	}
	if doc.Payload == nil {
		buf = append(buf, 0)
	} else {
		buf = binary.AppendUvarint(buf, uint64(len(doc.Payload))+1)
		buf = append(buf, doc.Payload...)
	}
	return buf
}

// DecodeWALBody decodes a WAL body written by AppendWALBody or, from earlier builds, as JSON.
func DecodeWALBody(body []byte) (Document, error) {
	var d Document
	if len(body) == 0 {
		return d, fmt.Errorf("empty WAL record")
	}
	if body[0] == '{' {
		err := json.Unmarshal(body, &d)
		return d, err
	}
	if body[0] != walBinary {
		return d, fmt.Errorf("unknown WAL record version %d", body[0])
	}
	pos := 1
	bad := fmt.Errorf("corrupt WAL record")
	uv := func() (uint64, bool) {
		v, n := binary.Uvarint(body[pos:])
		if n <= 0 {
			return 0, false
		}
		pos += n
		return v, true
	}
	bytesN := func(n uint64) ([]byte, bool) {
		if n > uint64(len(body)-pos) {
			return nil, false
		}
		b := body[pos : pos+int(n)]
		pos += int(n)
		return b, true
	}
	str := func() (string, bool) {
		n, ok := uv()
		if !ok {
			return "", false
		}
		b, ok := bytesN(n)
		return string(b), ok
	}
	var ok bool
	if d.ID, ok = uv(); !ok {
		return d, bad
	}
	if d.Key, ok = str(); !ok {
		return d, bad
	}
	nf, ok := uv()
	if !ok || nf > uint64(len(body)) {
		return d, bad
	}
	if nf > 0 {
		d.Fields = make(map[string]string, nf-1)
		for i := uint64(1); i < nf; i++ {
			k, ok1 := str()
			v, ok2 := str()
			if !ok1 || !ok2 {
				return d, bad
			}
			d.Fields[k] = v
		}
	}
	np, ok := uv()
	if !ok {
		return d, bad
	}
	if np > 0 {
		b, ok := bytesN(np - 1)
		if !ok {
			return d, bad
		}
		d.Payload = append([]byte{}, b...)
	}
	if pos != len(body) {
		return d, bad
	}
	return d, nil
}
