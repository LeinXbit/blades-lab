package gateway

import (
	"encoding/json"
	"sync"
)

// maxFrames bounds the per-run replay buffer. A client that falls further behind
// than this reconnects and is told about the gap instead of silently losing
// events.
const maxFrames = 512

// frame is one SSE event: a monotonically increasing sequence number plus the
// event name and its JSON payload as it will appear on the wire.
type frame struct {
	seq  int64
	name string
	data []byte
}

// stream is the per-run event journal plus its live subscribers. Keeping events
// here (instead of writing them straight from the agent loop to the HTTP
// response) is what makes a dropped connection recoverable: the run keeps
// producing, the frames stay, and a reconnect replays from Last-Event-ID.
type stream struct {
	mu     sync.Mutex
	seq    int64
	frames []frame
	subs   map[chan frame]struct{}
	done   bool
}

func newStream() *stream {
	return &stream{subs: make(map[chan frame]struct{})}
}

// publish assigns the next sequence number and fans the frame out to every
// subscriber. A subscriber whose buffer is full is dropped: it can reconnect
// with Last-Event-ID and replay the tail, which is cheaper than blocking the
// agent loop on a slow reader.
func (s *stream) publish(name string, payload any) {
	if name == "" || payload == nil {
		return
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.seq++
	f := frame{seq: s.seq, name: name, data: data}

	s.frames = append(s.frames, f)
	if len(s.frames) > maxFrames {
		s.frames = append([]frame(nil), s.frames[len(s.frames)-maxFrames:]...)
	}

	for ch := range s.subs {
		select {
		case ch <- f:
		default:
			delete(s.subs, ch)
			close(ch)
		}
	}
}

// finish closes every subscriber and marks the journal complete. Published
// frames stay readable so a late reconnect can still replay the tail.
func (s *stream) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = true
	for ch := range s.subs {
		delete(s.subs, ch)
		close(ch)
	}
}

// subscribe replays frames with seq >= from and returns a live channel for what
// comes next. gap reports that from was older than the buffer, so the caller
// knows the replay is not continuous with what the client already saw.
//
// subscribe is atomic with publish: no frame is both replayed and delivered
// live, and none is lost between the two.
func (s *stream) subscribe(from int64) (replay []frame, live chan frame, gap bool, cancel func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if from < 1 {
		from = 1
	}
	if len(s.frames) > 0 && from < s.frames[0].seq {
		gap = true
		from = s.frames[0].seq
	}
	for _, f := range s.frames {
		if f.seq >= from {
			replay = append(replay, f)
		}
	}

	live = make(chan frame, 256)
	if s.done {
		close(live)
		return replay, live, gap, func() {}
	}
	s.subs[live] = struct{}{}

	cancel = func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, ok := s.subs[live]; ok {
			delete(s.subs, live)
			close(live)
		}
	}
	return replay, live, gap, cancel
}

// head returns the newest sequence number.
func (s *stream) head() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}
