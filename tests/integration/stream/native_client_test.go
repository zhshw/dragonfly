// Copyright 2026, DragonflyDB authors. All rights reserved.
// See LICENSE for licensing terms.
//

package stream

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

const (
	helloOp uint16 = iota + 1
	authOp
	infoOp
	enqueueOp
	takeOp
	ackOp
	nackOp
	failedOp
	enqueueKeyOp
	forwardNATSOp
	moveSlotOp
)

const (
	ok                  = 0
	notLeader           = 6
	unavailable         = 7
	queueFull           = 8
	outcomeUnknown      = 9
	idempotencyConflict = 10
	staleToken          = 11
	tokenAlreadySettled = 12
	outOfRange          = 13
	responseTooSmall    = 14
	maxFrame            = 4 << 20
)

var be = binary.BigEndian

type streamClient struct {
	net.Conn
	resource []byte
	next     uint64
	timeout  time.Duration
}

type response struct {
	op          uint16
	correlation uint64
	code        uint16
	body        []byte
}

type streamInfo struct {
	role       byte
	ready      bool
	leader     string
	readyCount uint64
	inflight   uint64
}

func frame(op uint16, correlation uint64, payload []byte) []byte {
	result := be.AppendUint32(nil, uint32(12+len(payload)))
	result = be.AppendUint16(result, op)
	result = be.AppendUint16(result, 0)
	result = be.AppendUint64(result, correlation)
	return append(result, payload...)
}

func dialStream(address string, queue [16]byte, timeout time.Duration) (*streamClient, error) {
	return dialStreamAs(address, queue, timeout, "stream", password)
}

func dialStreamAs(address string, queue [16]byte, timeout time.Duration, user, credential string) (*streamClient, error) {
	conn, err := net.DialTimeout("tcp4", address, timeout)
	if err != nil {
		return nil, err
	}
	client := &streamClient{Conn: conn, resource: be.AppendUint32(queue[:], 0), next: 2, timeout: timeout}
	if err := client.handshake(user, credential); err != nil {
		conn.Close()
		return nil, err
	}
	return client, nil
}

func (c *streamClient) handshake(user, credential string) error {
	body := be.AppendUint16(nil, 1)
	body = be.AppendUint16(body, 1)
	body = be.AppendUint32(body, maxFrame)
	hello := append([]byte("DFLYSTRM"), frame(helloOp, 1, body)...)
	// Split the preface, length and payload across writes.
	for _, part := range [][]byte{hello[:3], hello[3:9], hello[9:17], hello[17:]} {
		if err := c.write(part); err != nil {
			return err
		}
	}
	r, err := c.receive()
	if err != nil {
		return err
	}
	if r.op != helloOp || r.correlation != 1 || r.code != ok || len(r.body) != 12 ||
		be.Uint16(r.body) != 1 || be.Uint32(r.body[2:]) != maxFrame ||
		be.Uint16(r.body[6:]) != 4 || be.Uint32(r.body[8:]) != 5000 {
		return fmt.Errorf("unexpected HELLO reply: %+v", r)
	}
	auth := append(be.AppendUint16(nil, uint16(len(user))), user...)
	auth = append(be.AppendUint32(auth, uint32(len(credential))), credential...)
	r, err = c.call(authOp, auth)
	if err == nil && (r.code != ok || len(r.body) != 0) {
		err = fmt.Errorf("unexpected AUTH reply: %+v", r)
	}
	return err
}

func (c *streamClient) write(data []byte) error {
	c.SetWriteDeadline(time.Now().Add(c.timeout))
	_, err := c.Write(data)
	return err
}

func (c *streamClient) receive() (response, error) {
	var header [16]byte
	c.SetReadDeadline(time.Now().Add(c.timeout))
	if _, err := io.ReadFull(c, header[:]); err != nil {
		return response{}, err
	}
	size := be.Uint32(header[:])
	if size < 14 || size > maxFrame || be.Uint16(header[6:]) != 1 {
		return response{}, fmt.Errorf("invalid Stream response header: %x", header)
	}
	payload := make([]byte, size-12)
	_, err := io.ReadFull(c, payload)
	return response{be.Uint16(header[4:]), be.Uint64(header[8:]), be.Uint16(payload), payload[2:]}, err
}

func (c *streamClient) send(op uint16, payload []byte) (uint64, error) {
	id := c.next
	c.next++
	return id, c.write(frame(op, id, payload))
}

func (c *streamClient) call(op uint16, payload []byte) (response, error) {
	id, err := c.send(op, payload)
	if err != nil {
		return response{}, err
	}
	r, err := c.receive()
	if err == nil && (r.op != op || r.correlation != id) {
		err = fmt.Errorf("unexpected response op %d correlation %d for op %d correlation %d", r.op, r.correlation, op, id)
	}
	return r, err
}

func (c *streamClient) info() (streamInfo, error) {
	r, err := c.call(infoOp, c.resource)
	if err != nil {
		return streamInfo{}, err
	}
	if r.code != ok || len(r.body) < 74 {
		return streamInfo{}, fmt.Errorf("invalid INFO response: %+v", r)
	}
	hostEnd := 28 + int(be.Uint16(r.body[26:]))
	if len(r.body) != hostEnd+46 {
		return streamInfo{}, fmt.Errorf("invalid INFO body: %x", r.body)
	}
	return streamInfo{
		role:       r.body[24],
		ready:      r.body[25] == 1,
		leader:     fmt.Sprintf("%s:%d", r.body[28:hostEnd], be.Uint16(r.body[hostEnd:])),
		readyCount: be.Uint64(r.body[hostEnd+22:]),
		inflight:   be.Uint64(r.body[hostEnd+30:]),
	}, nil
}

func (c *streamClient) enqueuePayload(id [16]byte, messages ...[]byte) []byte {
	payload := append(append([]byte(nil), c.resource...), id[:]...)
	payload = be.AppendUint16(payload, uint16(len(messages)))
	for _, message := range messages {
		payload = append(be.AppendUint32(payload, uint32(len(message))), message...)
	}
	return payload
}
