package nps_mux

import (
	"encoding/binary"
	"errors"
	"io"
)

// The wire format is unchanged: flag, little endian stream ID, followed by
// either a window update or a length-prefixed payload for the data flags.
type muxPackager struct {
	header  [13]byte
	flag    uint8
	id      int32
	window  uint64
	content []byte
	next    *muxPackager
}

func (p *muxPackager) Set(flag uint8, id int32, data interface{}) error {
	p.flag, p.id = flag, id
	switch flag {
	case muxPingFlag, muxPingReturn, muxNewMsg, muxNewMsgPart:
		b := data.([]byte)
		if len(b) == 0 || len(b) > maximumSegmentSize {
			return errors.New("mux: invalid segment size")
		}
		p.content = windowBuff.Get()[:len(b)]
		copy(p.content, b)
	case muxMsgSendOk:
		p.window = data.(uint64)
	}
	return nil
}

func (p *muxPackager) Pack(w io.Writer) error {
	p.header[0] = p.flag
	binary.LittleEndian.PutUint32(p.header[1:5], uint32(p.id))
	size := 5
	switch p.flag {
	case muxPingFlag, muxPingReturn, muxNewMsg, muxNewMsgPart:
		size = 7
		binary.LittleEndian.PutUint16(p.header[5:7], uint16(len(p.content)))
	case muxMsgSendOk:
		size = 13
		binary.LittleEndian.PutUint64(p.header[5:13], p.window)
	}
	if _, err := w.Write(p.header[:size]); err != nil {
		return err
	}
	if len(p.content) != 0 {
		_, err := w.Write(p.content)
		return err
	}
	return nil
}

func (p *muxPackager) UnPack(r io.Reader) (uint16, error) {
	if _, err := io.ReadFull(r, p.header[:5]); err != nil {
		return 0, err
	}
	p.flag = p.header[0]
	p.id = int32(binary.LittleEndian.Uint32(p.header[1:5]))
	switch p.flag {
	case muxPingFlag, muxPingReturn, muxNewMsg, muxNewMsgPart:
		if _, err := io.ReadFull(r, p.header[5:7]); err != nil {
			return 0, err
		}
		n := binary.LittleEndian.Uint16(p.header[5:7])
		if n == 0 || n > maximumSegmentSize {
			return 0, errors.New("mux: invalid segment size")
		}
		p.content = windowBuff.Get()[:n]
		_, err := io.ReadFull(r, p.content)
		return n + 7, err
	case muxMsgSendOk:
		if _, err := io.ReadFull(r, p.header[5:13]); err != nil {
			return 0, err
		}
		p.window = binary.LittleEndian.Uint64(p.header[5:13])
		return 13, nil
	}
	return 5, nil
}

func (p *muxPackager) reset() {
	if p.content != nil {
		windowBuff.Put(p.content)
	}
	p.content, p.next = nil, nil
}
