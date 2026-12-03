package pool

import "sync"

// subscriber delivers events to one callback from its own goroutine, so a
// slow subscriber delays only itself.
//
// The queue is not bounded: dropping events would break subscribers that
// track instance availability. A subscriber that falls behind can resync
// from Pool.Instances at any time.
type subscriber[M any] struct {
	fn func(Event[M])

	mu    sync.Mutex
	queue []Event[M]

	wake     chan struct{}
	stop     chan struct{} // closed by cancel: drop pending events
	flush    chan struct{} // closed by the pool: deliver pending events
	stopOnce sync.Once
	done     chan struct{}
}

func newSubscriber[M any](fn func(Event[M])) *subscriber[M] {
	s := &subscriber[M]{
		fn:    fn,
		wake:  make(chan struct{}, 1),
		stop:  make(chan struct{}),
		flush: make(chan struct{}),
		done:  make(chan struct{}),
	}
	go s.run()
	return s
}

func (s *subscriber[M]) push(ev Event[M]) {
	s.mu.Lock()
	s.queue = append(s.queue, ev)
	s.mu.Unlock()

	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *subscriber[M]) run() {
	defer close(s.done)
	for {
		select {
		case <-s.stop:
			return
		case <-s.flush:
			s.deliver()
			return
		case <-s.wake:
			if !s.deliver() {
				return
			}
		}
	}
}

// deliver calls the callback for the queued events. It returns false if the
// subscriber is canceled.
func (s *subscriber[M]) deliver() bool {
	for {
		s.mu.Lock()
		events := s.queue
		s.queue = nil
		s.mu.Unlock()

		if len(events) == 0 {
			return true
		}
		for _, ev := range events {
			select {
			case <-s.stop:
				return false
			default:
			}
			s.fn(ev)
		}
	}
}

func (s *subscriber[M]) cancel() {
	s.stopOnce.Do(func() { close(s.stop) })
}

// Subscribe registers a callback for pool events. Each subscriber has its own
// queue and goroutine: callbacks of one subscriber are called sequentially in
// the order of events, and a slow callback does not delay other subscribers.
//
// The returned function cancels the subscription; pending events are
// dropped. It may be called from the callback.
func (p *Pool[M]) Subscribe(fn func(Event[M])) (cancel func()) {
	s := newSubscriber(fn)

	p.mu.Lock()
	if p.state == stateClosed {
		p.mu.Unlock()
		s.cancel()
		return func() {}
	}
	p.subSeq++
	id := p.subSeq
	p.subs[id] = s
	p.mu.Unlock()

	return func() {
		p.mu.Lock()
		delete(p.subs, id)
		p.mu.Unlock()
		s.cancel()
	}
}

func (p *Pool[M]) emitLocked(ev Event[M]) {
	for _, s := range p.subs {
		s.push(ev)
	}
}

// flushSubscribersLocked makes every subscriber deliver its pending events
// and stop. The pool does not wait for that: a blocked callback must not
// block Close.
func (p *Pool[M]) flushSubscribersLocked() {
	for id, s := range p.subs {
		close(s.flush)
		delete(p.subs, id)
	}
}
