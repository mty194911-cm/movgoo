package delivery

import (
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"time"

	"github.com/quic-go/quic-go/quicvarint"
)

type packet struct {
	frame        []byte
	id           uint64
	due, expires time.Time
	copies       int
}

type schedule []*packet

func (q schedule) Len() int      { return len(q) }
func (q schedule) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q schedule) Less(i, j int) bool {
	if q[i].due.Equal(q[j].due) {
		return q[i].id < q[j].id
	}
	return q[i].due.Before(q[j].due)
}

func (q *schedule) Push(value any) { *q = append(*q, value.(*packet)) }
func (q *schedule) Pop() any {
	last := len(*q) - 1
	item := (*q)[last]
	(*q)[last] = nil
	*q = (*q)[:last]
	return item
}

func (e *Endpoint) sendLoop() error {
	queue := make(schedule, 0, pendingPackets)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var id uint64
	for e.ctx.Err() == nil {
		var tick <-chan time.Time
		if len(queue) != 0 {
			timer.Reset(time.Until(queue[0].due))
			tick = timer.C
		}
		select {
		case <-e.ctx.Done():
			return context.Cause(e.ctx)
		case item := <-e.input:
			id++
			if id == 0 || (e.adaptive() && id > quicvarint.Max) {
				return errors.New("UDP association sequence exhausted")
			}
			item.id = id
			if e.adaptive() {
				// Encode backwards into the reserved prefix, without moving payload bytes.
				item.frame = item.frame[frameHeader-1-quicvarint.Len(id):]
				item.frame[0] = frameTag
				_ = quicvarint.Append(item.frame[:1], id)
			} else {
				binary.BigEndian.PutUint64(item.frame[1:frameHeader], id)
			}
			heap.Push(&queue, item)
		case <-tick:
			item := heap.Pop(&queue).(*packet)
			if time.Now().Before(item.expires) {
				err := ErrOversize
				if !e.adaptive() || len(item.frame) <= e.slide.budget() {
					err = e.submit(item.frame)
				}
				if err == nil {
					e.sent.Add(1)
				} else if e.adaptive() && errors.Is(err, ErrOversize) {
					payload := item.frame[1+quicvarint.Len(item.id):]
					err = e.slide.streamPacket(smallStream, item.id, payload)
					if err == nil {
						<-e.slots
						continue
					}
					if !errors.Is(err, ErrQueueFull) {
						return err
					}
				} else if !errors.Is(err, ErrQueueFull) && !errors.Is(err, ErrOversize) {
					return err
				}
				item.copies++
				item.due = time.Now().Add(copyGap)
				if item.copies < copyCount && item.due.Before(item.expires) {
					heap.Push(&queue, item)
					break
				}
			}
			<-e.slots
		}
		timer.Stop()
	}
	return context.Cause(e.ctx)
}
