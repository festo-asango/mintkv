package store

// deque is a growable ring buffer: O(1) amortised push and pop at both ends
// and O(1) indexed access. LPUSH on a plain slice copies the whole list each
// time (quadratic for a list built with LPUSH), which redis-benchmark exposes
// immediately.
type deque struct {
	buf        [][]byte
	head, size int
}

func (d *deque) Len() int { return d.size }

func (d *deque) grow() {
	n := len(d.buf) * 2
	if n == 0 {
		n = 8
	}
	nb := make([][]byte, n)
	for i := 0; i < d.size; i++ {
		nb[i] = d.buf[(d.head+i)%len(d.buf)]
	}
	d.buf, d.head = nb, 0
}

func (d *deque) PushFront(v []byte) {
	if d.size == len(d.buf) {
		d.grow()
	}
	d.head = (d.head - 1 + len(d.buf)) % len(d.buf)
	d.buf[d.head] = v
	d.size++
}

func (d *deque) PushBack(v []byte) {
	if d.size == len(d.buf) {
		d.grow()
	}
	d.buf[(d.head+d.size)%len(d.buf)] = v
	d.size++
}

func (d *deque) PopFront() []byte {
	v := d.buf[d.head]
	d.buf[d.head] = nil // let the GC reclaim it
	d.head = (d.head + 1) % len(d.buf)
	d.size--
	return v
}

func (d *deque) PopBack() []byte {
	i := (d.head + d.size - 1) % len(d.buf)
	v := d.buf[i]
	d.buf[i] = nil
	d.size--
	return v
}

func (d *deque) At(i int) []byte { return d.buf[(d.head+i)%len(d.buf)] }
