package main

import (
	"encoding/csv"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/appwrite/sdk-for-go/appwrite"
	"github.com/appwrite/sdk-for-go/databases"
	"github.com/joho/godotenv"
)

const WorkerCount = 50

// Record represents a single CSV row
type Record struct {
	ID               string
	FullName         string
	Email            string
	ActiveStatus     bool
	SubscriptionTier string
}

// Job represents a single upload task
type Job struct {
	Record Record
	RowNum int
}

func main() {
	// Load .env file
	err := godotenv.Load()
	if err != nil {
		log.Println("Warning: .env file not found. Using system environment variables.")
	}

	startTime := time.Now()
	fmt.Printf("Starting migration at %s\n", startTime.Format(time.RFC3339))

	// Load configuration from environment variables
	endpoint := os.Getenv("APPWRITE_ENDPOINT")
	projectID := os.Getenv("PROJECT_ID")
	apiKey := os.Getenv("API_KEY")
	databaseID := os.Getenv("DATABASE_ID")
	collectionID := os.Getenv("COLLECTION_ID")

	// Validate required environment variables
	if endpoint == "" || projectID == "" || apiKey == "" || databaseID == "" || collectionID == "" {
		log.Fatal("Missing required environment variables. Please check your .env file.")
	}

	// Initialize Appwrite client
	client := appwrite.NewClient(
		appwrite.WithEndpoint(endpoint),
		appwrite.WithProject(projectID),
		appwrite.WithKey(apiKey),
	)

	database := appwrite.NewDatabases(client)

	// Open CSV file
	csvFile, err := os.Open("large_dataset.csv")
	if err != nil {
		log.Fatalf("Failed to open CSV file: %v", err)
	}
	defer csvFile.Close()

	reader := csv.NewReader(csvFile)

	// Skip header row
	_, err = reader.Read()
	if err != nil {
		log.Fatalf("Failed to read CSV header: %v", err)
	}

	// Create channels for job distribution
	jobChan := make(chan Job, WorkerCount*2) // Buffered channel
	var wg sync.WaitGroup

	// Start worker pool
	for i := 0; i < WorkerCount; i++ {
		wg.Add(1)
		go worker(i, jobChan, &wg, database, databaseID, collectionID)
	}

	// Read CSV and send jobs to workers
	rowNum := 1
	recordsRead := 0
	for {
		row, err := reader.Read()
		if err != nil {
			if err.Error() == "EOF" {
				break
			}
			log.Printf("Error reading CSV row: %v", err)
			continue
		}

		// Parse CSV row into Record struct
		record, err := parseRecord(row)
		if err != nil {
			log.Printf("Error parsing row %d: %v", rowNum, err)
			rowNum++
			continue
		}

		// Send job to worker pool
		jobChan <- Job{
			Record: record,
			RowNum: rowNum,
		}
		recordsRead++
		rowNum++
	}

	// Close job channel and wait for all workers to finish
	close(jobChan)
	wg.Wait()

	endTime := time.Now()
	duration := endTime.Sub(startTime)
	fmt.Printf("\nMigration complete at %s\n", endTime.Format(time.RFC3339))
	fmt.Printf("Total time: %v\n", duration)
	fmt.Printf("Records processed: %d\n", recordsRead)
	if recordsRead > 0 {
		fmt.Printf("Average time per record: %v\n", duration/time.Duration(recordsRead))
	}
}

// worker processes jobs from the job channel
func worker(id int, jobChan <-chan Job, wg *sync.WaitGroup, database *databases.Databases, databaseID, collectionID string) {
	defer wg.Done()

	successCount := 0
	errorCount := 0

	for job := range jobChan {
		err := uploadRecord(database, databaseID, collectionID, job.Record)
		if err != nil {
			errorCount++
			log.Printf("Worker %d: Failed to upload row %d (ID: %s): %v", id, job.RowNum, job.Record.ID, err)
		} else {
			successCount++
			if successCount%100 == 0 {
				fmt.Printf("Worker %d: Successfully uploaded %d records\n", id, successCount)
			}
		}
	}

	fmt.Printf("Worker %d finished: %d successful, %d errors\n", id, successCount, errorCount)
}

// parseRecord converts a CSV row into a Record struct
func parseRecord(row []string) (Record, error) {
	if len(row) != 5 {
		return Record{}, fmt.Errorf("invalid row length: expected 5 columns, got %d", len(row))
	}

	activeStatus, err := strconv.ParseBool(row[3])
	if err != nil {
		return Record{}, fmt.Errorf("invalid active_status value: %v", err)
	}

	return Record{
		ID:               row[0],
		FullName:         row[1],
		Email:            row[2],
		ActiveStatus:     activeStatus,
		SubscriptionTier: row[4],
	}, nil
}

// uploadRecord uploads a single record to Appwrite
func uploadRecord(database *databases.Databases, databaseID, collectionID string, record Record) error {
	// Create document data (removed "id" - it's set as document ID, not an attribute)
	documentData := map[string]interface{}{
		"full_name":         record.FullName,
		"email":             record.Email,
		"active_status":     record.ActiveStatus, // Send boolean directly, not string
		"subscription_tier": record.SubscriptionTier,
	}

	_, err := database.CreateDocument(
		databaseID,
		collectionID,
		record.ID, // Use the UUID as document ID
		documentData,
	)

	return err
}
