package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

func main() {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":         "localhost:41839",
		"group.id":                  "kafka-go",
		"auto.offset.reset":         "earliest",
		"fetch.min.bytes":           1024,
		"fetch.wait.max.ms":         100,
		"max.partition.fetch.bytes": 1048576,
		"go.events.channel.enable":  true,
		"go.events.channel.size":    1000,
	})

	if err != nil {
		log.Printf("failed to create consumer: %v", err)
		os.Exit(1)
	}
	topic := "orders"
	err = consumer.SubscribeTopics([]string{topic}, nil)
	if err != nil {
		log.Printf("failed to subscribe to topics: %v", err)
		consumer.Close()
		os.Exit(1)
	}

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	count := 0
	var start time.Time
	messageReceived := false
	idleTimeout := 5 * time.Second
	lastMessageTime := time.Now()

	run := true
	for run {
		select {
		case sig := <-sigchan:
			fmt.Printf("\ncaught signal %v: terminating...\n", sig)
			run = false
		case ev := <-consumer.Events():
			switch e := ev.(type) {
			case *kafka.Message:
				if !messageReceived {
					start = time.Now()
					messageReceived = true
				}

				lastMessageTime = time.Now()
				count++

				if count%10000 == 0 {
					fmt.Printf("Consumed %d messages...\n", count)
				}

				fmt.Printf("consumed event from topic %s: key = %-10s value = %s\n", *e.TopicPartition.Topic, string(e.Key), string(e.Value))

			case kafka.Error:
				fmt.Printf("Error: %v\n", e)
			}
		case <-time.After(idleTimeout):
			if messageReceived && time.Since(lastMessageTime) > idleTimeout {
				fmt.Println("\nNo messages for 5 seconds, stopping...")
				run = false
			}
		}
	}

	// performance metrics
	if messageReceived {
		elapsed := time.Since(start)
		eventsPerSecond := float64(count) / elapsed.Seconds()

		fmt.Println("Total events consumed: %d", count)
		fmt.Println("Total time: %v", elapsed)
		fmt.Println("Throughput: %.2f events/second", eventsPerSecond)
		fmt.Println("average latency: %.2f ms/event", elapsed.Seconds()*1000/float64(count))
	} else {
		fmt.Println("no messages consumed")
	}

	consumer.Close()
}
