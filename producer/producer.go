package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

type FlightData struct {
	FlightDate string  `json:"FL_DATE"`
	DepDelay   int     `json:"DEP_DELAY"`
	ArrDelay   int     `json:"ARR_DELAY"`
	AirTime    int     `json:"AIR_TIME"`
	Distance   int     `json:"DISTANCE"`
	DepTime    float64 `json:"DEP_TIME"`
	ArrTime    float64 `json:"ARR_TIME"`
}

func main() {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":   "localhost:41839",
		"acks":                "all",
		"linger.ms":           10,
		"batch.size":          100000,
		"compression.type":    "snappy",
		"go.delivery.reports": false,
	})
	if err != nil {
		log.Printf("failed to create producer: %s", err)
		os.Exit(1)
	}

	// Open and read the JSON file
	file, err := os.Open("data.json")
	if err != nil {
		log.Printf("failed to open data.json: %v", err)
		os.Exit(1)
	}
	defer file.Close()

	topic := "orders"
	count := 0
	start := time.Now()

	// Read line by line (NDJSON format)
	decoder := json.NewDecoder(file)

	for decoder.More() {
		var data FlightData
		err := decoder.Decode(&data)
		if err != nil {
			log.Printf("failed to parse JSON line: %v", err)
			continue
		}

		key := strconv.FormatInt(time.Now().UnixNano(), 10)

		valueBytes, err := json.Marshal(data)
		if err != nil {
			log.Printf("failed to marshal data: %v", err)
			continue
		}

		producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
			Key:            []byte(key),
			Value:          valueBytes,
		}, nil)

		count++
		if count%10000 == 0 {
			fmt.Printf("Produced %d messages...\n", count)
		}
	}

	fmt.Printf("Total messages produced: %d\n", count)

	producer.Flush(30 * 1000)

	elapsed := time.Since(start)
	eventsPerSecond := float64(count) / elapsed.Seconds()

	fmt.Printf("Total events produced: %d\n", count)
	fmt.Printf("Total time: %v\n", elapsed)
	fmt.Printf("Throughput: %.2f events/second\n", eventsPerSecond)
	fmt.Printf("Average latency: %.2f ms/event\n", elapsed.Seconds()*1000/float64(count))

	producer.Close()
}
