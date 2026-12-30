package conn

import (
	"testing"

	"ehang.io/nps/lib/file"
)

func TestIncompleteControlMessagesReturnErrors(t *testing.T) {
	for _, raw := range [][]byte{nil, makeFrame("", nil), makeFrame("", []byte("null")), makeFrame("", []byte("{")), makeFrame("", []byte("{}"))[:5]} {
		for _, decode := range []func(*Conn) error{
			func(c *Conn) error { _, err := c.GetLinkInfo(); return err },
			func(c *Conn) error { _, err := c.GetHostInfo(); return err },
			func(c *Conn) error { _, err := c.GetTaskInfo(); return err },
			func(c *Conn) error { _, err := c.GetConfigInfo(); return err },
		} {
			b := new(frameBuffer)
			b.buf.Write(raw)
			if err := decode(NewConn(b)); err == nil {
				t.Fatal("accepted an incomplete control message")
			}
		}
	}
}

func TestConfigurationIdentityAssignedServerSide(t *testing.T) {
	c := NewConn(new(frameBuffer))
	sent := file.NewClient("fixture", false, true)
	sent.Id, sent.NowConn = 5, 3
	sent.Cnf.Compress = true
	if _, err := c.SendInfo(sent, ""); err != nil {
		t.Fatal(err)
	}
	client, err := c.GetConfigInfo()
	if err != nil {
		t.Fatal(err)
	}
	if client.Id != 0 || client.VerifyKey != "" || client.NowConn != 0 || !client.NoStore || client.NoDisplay || !client.Cnf.Compress {
		t.Fatal("unexpected temporary client state")
	}
}

func TestControlMessageLengths(t *testing.T) {
	c := NewConn(new(frameBuffer))
	for _, n := range []int{-1, (32 << 20) + 1} {
		if _, err := c.GetShortContent(n); err == nil {
			t.Fatal("expected an invalid length error")
		}
	}
	if b, err := c.GetShortContent(0); len(b) != 0 || err != nil {
		t.Fatal("empty status lists should still be supported")
	}
}
