package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	//task1()
	//task2()
	//task3()
	//task4()
	//task5()
	//task6()
	//task7()
	//task8()
}
func task1() {
	//not buffered
	{
		channel := make(chan int)
		go func() {
			channel <- 1

		}()
		fmt.Println(<-channel)

	}
	//buffered
	{
		channel := make(chan int, 2)
		go func() {
			var wg sync.WaitGroup
			for i := 1; i < 4; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					channel <- i
					fmt.Printf("wrote %d to channel\n", i)
				}()
				wg.Wait()
			}
			close(channel)
		}()

		for range 3 {
			fmt.Println("printing : ", <-channel)
		}

	}
}
func task2() {
	{
		//using time.After()
		fruits := []string{
			"orange",
			"apple",
			"banana",
			"peach",
			"pear",
		}
		channel1 := make(chan string)
		channel2 := make(chan string)

		go func() {
			for _, value := range fruits {
				time.Sleep(4 * time.Second)
				fmt.Printf("value : %s to channel1\n", value)
				channel1 <- value
			}
			close(channel1)

		}()
		go func() {
			for _, value := range fruits {
				time.Sleep(5 * time.Second)
				fmt.Printf("value : %s to channel2\n", value)
				channel2 <- value
			}
			close(channel2)
		}()
		to := time.After(3 * time.Second)
		select {
		case msg := <-channel1:
			fmt.Printf("message from channel1 : %s\n", msg)

		case msg := <-channel2:
			fmt.Printf("message from channel2 : %s\n", msg)

		case msg := <-to:
			fmt.Println("time out", msg)

		}
	}
	{
		//using time.NewTimer
		fruits := []string{
			"orange",
			"apple",
			"banana",
			"peach",
			"pear",
		}
		channel1 := make(chan string)
		channel2 := make(chan string)

		go func() {
			for _, value := range fruits {
				time.Sleep(2 * time.Second)
				fmt.Printf("value : %s to channel1\n", value)
				channel1 <- value
			}
			close(channel1)

		}()
		go func() {
			for _, value := range fruits {
				time.Sleep(time.Second)
				fmt.Printf("value : %s to channel2\n", value)
				channel2 <- value
			}
			close(channel2)
		}()
		timer := time.NewTimer(3 * time.Second)
		select {
		case msg := <-channel1:
			fmt.Printf("message from channel1 : %s\n", msg)
		case msg := <-channel2:
			fmt.Printf("message from channel2 : %s\n", msg)
		case msg := <-timer.C:
			fmt.Println("time out", msg)
		}
	}
}
func task3() {
	{
		channel := make(chan int)
		fmt.Print("working")
		for range 3 {
			time.Sleep(time.Second / 2)
			fmt.Print(".")

		}

		time.Sleep(time.Second / 2)

		select {
		case <-channel:
			fmt.Println("\ngot info")
		case <-time.After(5 * time.Second):
			fmt.Println("\ntime.After()")
		}
	}
	{
		channel := make(chan int)
		fmt.Print("working")
		for range 3 {
			time.Sleep(time.Second / 2)
			fmt.Print(".")

		}

		time.Sleep(time.Second / 2)

		timer := time.NewTimer(3 * time.Second)
		select {
		case <-channel:
			fmt.Println("\ngot info")
		case <-timer.C:
			fmt.Println("\ntime.NewTime()")
		}

	}
}
func task4() {
	{
		channel := make(chan int)

		go func() {
			for i := 0; i < 10; i++ {
				time.Sleep(time.Second / 2)
				fmt.Printf("writing to channel %d\n", i)
				channel <- i
			}
			close(channel)
		}()
		for val := range channel {
			fmt.Println(val)
		}
	}
	//reading from multiple gorutines
	{
		gorCount := 3
		var wg sync.WaitGroup
		channel := make(chan int, gorCount)
		for index := range gorCount {
			wg.Add(1)
			go func() {
				randNumber := rand.Intn(10)
				fmt.Printf("goroutine id #%d wrote %d to channel\n", index, randNumber)
				channel <- randNumber
				wg.Done()
			}()
		}
		wg.Wait()
		close(channel)
		for val := range channel {
			fmt.Println(val)
		}

	}
}
func task5() {
	{
		channel := make(chan int)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		var wg sync.WaitGroup
		defer cancel()
		wg.Add(1)
		go func() {
			for i := 0; i < 10; i++ {
				time.Sleep(time.Second)
				channel <- i
			}
		}()

		for {
			select {
			case <-ctx.Done():
				fmt.Println("context.WithTimeout")
				return
			case msg, ok := <-channel:
				if !ok {
					fmt.Println("channel is closed")
				} else {
					fmt.Println(msg)
				}
			}
		}
	}
	{
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		channel := make(chan int)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			work(ctx, channel)
			wg.Done()
		}()
		go func() {
			time.Sleep(5 * time.Second)
			cancel()
			wg.Done()
		}()
		wg.Wait()
	}

}
func work(ctx context.Context, channel chan int) {
	go func() {
		for i := 0; i < 10; i++ {
			time.Sleep(time.Second)
			channel <- i
		}
	}()
	for {
		select {
		case <-ctx.Done():
			fmt.Println("context with cancel")
			return
		case msg, open := <-channel:
			if !open {
				fmt.Println("channel is closed")
				return
			} else {
				fmt.Println(msg)
			}
		}
	}
}
func task6() {
	{
		//три воркера
		const workerCount = 3
		jobs := make(chan int, 10)
		results := make(chan int, 10)
		var wg sync.WaitGroup
		wg.Add(1)
		for i := 0; i < 5; i++ {
			fmt.Printf("putting %d into jobs channel\n", i)
			jobs <- i
		}
		close(jobs)
		wg.Add(workerCount)

		for i := 0; i < workerCount; i++ {
			go working(&wg, i, jobs, results)
		}

		go func() {
			wg.Wait()
			close(results)
			for val := range results {
				fmt.Println(val)
			}
		}()
		time.Sleep(200 * time.Millisecond)

	}
}
func working(wg *sync.WaitGroup, id int, jobs <-chan int, results chan<- int) {
	defer wg.Done()
	for val := range jobs {
		time.Sleep(50 * time.Millisecond)
		result := val * 2
		results <- result
		fmt.Printf("worker %d %d*2-%d\n", id, val, result)
	}
}

func task7() {
	{
		var wg sync.WaitGroup
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func() {
				fmt.Println(i)
				wg.Done()
			}()
		}
		wg.Wait()
	}
}

var count int64 = 0
var mu sync.Mutex

func task8() {
	{

		var wg sync.WaitGroup
		for i := 0; i < 50000; i++ {
			wg.Add(1)
			go func() {
				mu.Lock()
				count++
				mu.Unlock()
				wg.Done()
			}()
		}

		wg.Wait()
		fmt.Println(count)
	}
	{
		var wg sync.WaitGroup
		for i := 0; i < 50000; i++ {
			wg.Add(1)
			go func() {
				atomic.AddInt64(&count, 1)

				wg.Done()
			}()
		}

		wg.Wait()
		fmt.Println(count)
	}
}
