package main

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gocolly/colly"
)

// Basic job info from listings page
type JobSummary struct {
	StartDate     string `json:"start_date"`
	EndDate       string `json:"end_date"`
	Link          string `json:"link"`
	JobTitle      string `json:"job_title"`
	Board         string `json:"board"`
	Qualification string `json:"qualification"`
	AdvtNo        string `json:"advt_no"`
}

// Detailed job info from individual job pages
type JobDetails struct {
	Organization         string            `json:"organization"`
	PostName             string            `json:"post_name"`
	AdvertNo             string            `json:"advert_no"`
	ApplicationFee       string            `json:"application_fee"`
	StartDate            string            `json:"start_date"`
	EndDate              string            `json:"end_date"`
	MinAge               string            `json:"min_age"`
	MaxAge               string            `json:"max_age"`
	QualificationDetails []string          `json:"qualification_details"`
	SalaryDetails        []string          `json:"salary_details"`
	VacancyDetails       map[string]string `json:"vacancy_details"`
	ImportantLinks       map[string]string `json:"important_links"`
}

// Combined job information
type CompleteJobInfo struct {
	Summary JobSummary `json:"summary"`
	Details JobDetails `json:"details"`
}

type ScrapedJobsData struct {
	TotalJobs int               `json:"total_jobs"`
	ScrapedAt string            `json:"scraped_at"`
	Jobs      []CompleteJobInfo `json:"jobs"`
}

func main() {
	fmt.Println("Concurrent FreeJobAlert Web Scraper - FAST VERSION")

	// Step 1: Scrape main listings page
	jobSummaries := scrapeJobListings()
	fmt.Printf("Found %d job listings\n", len(jobSummaries))

	if len(jobSummaries) == 0 {
		fmt.Println("No jobs found in listings page")
		return
	}

	// Step 2: Scrape detailed information CONCURRENTLY
	completeJobs := scrapeJobDetailsConcurrently(jobSummaries, 15) // 10 concurrent workers

	// Step 3: Create final JSON output
	finalData := ScrapedJobsData{
		TotalJobs: len(completeJobs),
		ScrapedAt: time.Now().Format(time.RFC3339),
		Jobs:      completeJobs,
	}

	// Convert to JSON and save
	jsonData, err := json.MarshalIndent(finalData, "", "  ")
	if err != nil {
		fmt.Printf("Error converting to JSON: %s\n", err)
		return
	}

	// Save to file
	err = os.WriteFile("complete_jobs_data_concurrent.json", jsonData, 0644)
	if err != nil {
		fmt.Printf("Error saving JSON file: %s\n", err)
	} else {
		fmt.Printf("\nComplete job data saved to complete_jobs_data_concurrent.json\n")
	}

	fmt.Println("\nScraping completed!")
}

func scrapeJobDetailsConcurrently(jobSummaries []JobSummary, maxWorkers int) []CompleteJobInfo {
	// Channel to send jobs to workers
	jobChan := make(chan JobSummary, len(jobSummaries))

	// Channel to receive results
	resultChan := make(chan CompleteJobInfo, len(jobSummaries))

	// WaitGroup to wait for all workers to finish
	var wg sync.WaitGroup

	// Start worker goroutines
	for i := 0; i < maxWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			// Create a separate collector for each worker to avoid conflicts
			c := colly.NewCollector(
				colly.AllowedDomains("www.freejobalert.com"),
				colly.UserAgent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/101.0.4951.54 Safari/537.36"),
			)

			// Set up the scraping logic for this worker
			setupJobDetailScraper(c)

			for job := range jobChan {
				fmt.Printf("Worker %d processing: %s\n", workerID, job.JobTitle)

				details := scrapeJobDetailsWithCollector(c, job.Link)

				completeJob := CompleteJobInfo{
					Summary: job,
					Details: details,
				}

				resultChan <- completeJob

				// Small delay to be respectful to the server
				time.Sleep(200 * time.Millisecond)
			}
		}(i)
	}

	// Send all jobs to workers
	go func() {
		for _, job := range jobSummaries {
			jobChan <- job
		}
		close(jobChan)
	}()

	// Collect results
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// Gather all results
	var completeJobs []CompleteJobInfo
	for result := range resultChan {
		completeJobs = append(completeJobs, result)
	}

	fmt.Printf("Completed scraping %d job details concurrently\n", len(completeJobs))
	return completeJobs
}

func setupJobDetailScraper(c *colly.Collector) {
	c.OnError(func(r *colly.Response, err error) {
		fmt.Printf("Error scraping %s: %s\n", r.Request.URL, err.Error())
	})
}

func scrapeJobDetailsWithCollector(c *colly.Collector, jobURL string) JobDetails {
	details := JobDetails{
		VacancyDetails:       make(map[string]string),
		ImportantLinks:       make(map[string]string),
		QualificationDetails: make([]string, 0),
		SalaryDetails:        make([]string, 0),
	}

	// Set up the HTML parsing for this specific request
	c.OnHTML(".table-container .scrollable-table tbody, tbody", func(e *colly.HTMLElement) {

		// Extract organization and post details from first rows
		e.ForEach("tr", func(i int, row *colly.HTMLElement) {
			rowText := strings.TrimSpace(row.Text)

			// Extract organization name and post details
			if i == 0 {
				lines := strings.Split(rowText, "\n")
				for _, line := range lines {
					line = strings.TrimSpace(line)
					if len(line) > 0 && !strings.Contains(line, "WWW.FREEJOBALERT.COM") &&
						!strings.Contains(line, "Download Mobile App") {
						if strings.Contains(line, "Advt No") {
							details.AdvertNo = extractAdvertNo(line)
						} else if details.Organization == "" &&
							(strings.Contains(strings.ToLower(line), "bank") ||
								strings.Contains(strings.ToLower(line), "development") ||
								strings.Contains(strings.ToLower(line), "industries") ||
								strings.Contains(strings.ToLower(line), "commission")) {
							details.Organization = line
						} else if details.PostName == "" && strings.Contains(strings.ToLower(line), "vacancy") {
							details.PostName = line
						}
					}
				}
			}
		})

		// Extract application fee
		e.ForEach("tr", func(i int, row *colly.HTMLElement) {
			rowText := strings.ToLower(strings.TrimSpace(row.Text))
			if strings.Contains(rowText, "application fee") {
				row.ForEach("li", func(j int, item *colly.HTMLElement) {
					itemText := strings.TrimSpace(item.Text)
					if len(itemText) > 0 && !strings.Contains(strings.ToLower(itemText), "application fee") {
						details.ApplicationFee = itemText
					}
				})
			}
		})

		// Extract important dates
		e.ForEach("tr", func(i int, row *colly.HTMLElement) {
			rowText := strings.ToLower(strings.TrimSpace(row.Text))
			if strings.Contains(rowText, "important dates") || strings.Contains(rowText, "starting date") {
				row.ForEach("li", func(j int, item *colly.HTMLElement) {
					itemText := strings.TrimSpace(item.Text)
					if strings.Contains(strings.ToLower(itemText), "starting date") {
						details.StartDate = extractDate(itemText)
					} else if strings.Contains(strings.ToLower(itemText), "last date") {
						details.EndDate = extractDate(itemText)
					}
				})
			}
		})

		// Extract age limits
		e.ForEach("tr", func(i int, row *colly.HTMLElement) {
			rowText := strings.ToLower(strings.TrimSpace(row.Text))
			if strings.Contains(rowText, "age limit") {
				row.ForEach("li", func(j int, item *colly.HTMLElement) {
					itemText := strings.TrimSpace(item.Text)
					if strings.Contains(strings.ToLower(itemText), "minimum age") {
						details.MinAge = extractAge(itemText)
					} else if strings.Contains(strings.ToLower(itemText), "maximum age") {
						details.MaxAge = extractAge(itemText)
					}
				})
			}
		})

		// Extract qualification details
		e.ForEach("tr", func(i int, row *colly.HTMLElement) {
			rowText := strings.ToLower(strings.TrimSpace(row.Text))
			if strings.Contains(rowText, "qualification") && !strings.Contains(rowText, "important links") {
				row.ForEach("li", func(j int, item *colly.HTMLElement) {
					itemText := strings.TrimSpace(item.Text)
					if len(itemText) > 0 && !strings.Contains(strings.ToLower(itemText), "qualification") {
						details.QualificationDetails = append(details.QualificationDetails, itemText)
					}
				})
			}
		})

		// Extract important links
		var isLinksSection bool
		e.ForEach("tr", func(i int, row *colly.HTMLElement) {
			rowText := strings.ToLower(strings.TrimSpace(row.Text))

			if strings.Contains(rowText, "important links") {
				isLinksSection = true
				return
			}

			if isLinksSection {
				cells := make([]string, 0)
				var linkURL string

				row.ForEach("td", func(j int, cell *colly.HTMLElement) {
					cellText := strings.TrimSpace(cell.Text)
					cells = append(cells, cellText)

					cell.ForEach("a", func(k int, link *colly.HTMLElement) {
						href := link.Attr("href")
						if href != "" && !strings.Contains(href, "freejobalert.com") {
							linkURL = href
						}
					})
				})

				if len(cells) == 2 && linkURL != "" {
					details.ImportantLinks[cells[0]] = linkURL
				} else if len(cells) == 2 {
					row.ForEach("td:last-child a", func(k int, link *colly.HTMLElement) {
						href := link.Attr("href")
						if href != "" {
							details.ImportantLinks[cells[0]] = href
						}
					})
				}
			}
		})
	})

	// Visit the job detail page
	err := c.Visit(jobURL)
	if err != nil {
		fmt.Printf("Failed to visit job details page: %s\n", err)
	}

	return details
}

func scrapeJobListings() []JobSummary {
	var jobs []JobSummary

	c := colly.NewCollector(
		colly.AllowedDomains("www.freejobalert.com"),
		colly.UserAgent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/101.0.4951.54 Safari/537.36"),
	)

	// Target the main job listings table
	c.OnHTML("table tr", func(e *colly.HTMLElement) {
		var cells []string

		e.ForEach("td", func(i int, td *colly.HTMLElement) {
			cells = append(cells, strings.TrimSpace(td.Text))
		})

		// Skip header rows and rows with insufficient data
		if len(cells) >= 7 {
			job := JobSummary{
				StartDate:     cells[0], // Post Date
				Board:         cells[1], // Recruitment Board
				JobTitle:      cells[2], // Exam / Post Name
				Qualification: cells[3], // Qualification
				AdvtNo:        cells[4], // Advertisement Number
				EndDate:       cells[5], // Last Date
			}

			// Extract job detail link
			e.ForEach("td:last-child a", func(_ int, link *colly.HTMLElement) {
				href := link.Attr("href")
				if href != "" {
					if strings.HasPrefix(href, "/") {
						job.Link = "https://www.freejobalert.com" + href
					} else {
						job.Link = href
					}
				}
			})

			// Only add jobs with valid data
			if job.StartDate != "" && job.EndDate != "" && job.JobTitle != "" && job.Link != "" {
				jobs = append(jobs, job)
			}
		}
	})

	c.OnError(func(r *colly.Response, err error) {
		fmt.Printf("Error scraping listings: %s\n", err.Error())
	})

	// Visit the main listings page
	err := c.Visit("https://www.freejobalert.com/latest-notifications/")
	if err != nil {
		fmt.Printf("Failed to visit listings page: %s\n", err)
	}

	return jobs
}

// Helper functions for data extraction
func extractDate(text string) string {
	re := regexp.MustCompile(`\d{2}-\d{2}-\d{4}`)
	matches := re.FindString(text)
	return matches
}

func extractAge(text string) string {
	re := regexp.MustCompile(`\d+\s*Years?`)
	matches := re.FindString(text)
	return strings.TrimSpace(matches)
}

func extractAdvertNo(text string) string {
	if strings.Contains(text, "Advt No") {
		parts := strings.Split(text, "Advt No")
		if len(parts) > 1 {
			return strings.TrimSpace(parts[1])
		}
	}
	return ""
}
