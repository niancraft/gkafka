package workerpool

import (
	"context"
	"errors"
	"sync"
)

type Task func(context.Context) error

type Pool struct {
	jobs chan Task
	wg   sync.WaitGroup
}

func New(size int, queueSize int) (*Pool, error) {
	if size <= 0 {
		return nil, errors.New("worker pool size must be greater than 0")
	}
	if queueSize < size {
		queueSize = size
	}
	pool := &Pool{jobs: make(chan Task, queueSize)}
	pool.wg.Add(size)
	for i := 0; i < size; i++ {
		go func() {
			defer pool.wg.Done()
			for task := range pool.jobs {
				if task != nil {
					_ = task(context.Background())
				}
			}
		}()
	}
	return pool, nil
}

func (p *Pool) Submit(task Task) error {
	if task == nil {
		return nil
	}
	p.jobs <- task
	return nil
}

func (p *Pool) Close() {
	close(p.jobs)
	p.wg.Wait()
}
