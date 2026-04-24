package main

import (
    "encoding/json"  // ← for json.NewDecoder
    "fmt"
    "net/http"
    "time"           // ← for time.Second
    "github.com/spf13/cobra"
)
type CoinData struct {
	Usd float64 `json:"usd"`
	UsdMarketCap float64 `json:"usd_market_cap"`
	Usd24hChange float64 `json:"usd_24h_change"`
}

type ApiResponse map[string]CoinData

type CoinPrice struct {
	Name string 
	Usd float64
	UsdMarketCap float64
	Usd24hChange float64
}

type CoinGeckoClient struct{
	httpClient *http.Client
	baseURL string
}

func NewCoinGeckoClient() *CoinGeckoClient {
	return &CoinGeckoClient{
		httpClient: &http.Client{
			Timeout: time.Second * 5,
		},
		baseURL: "https://api.coingecko.com/api/v3/simple/price",
	}
}

func (c *CoinGeckoClient) GetCoinPrice(coinID string) (*CoinPrice, error) {
	url := fmt.Sprintf("%s?ids=%s&vs_currencies=usd&include_market_cap=true&include_24hr_change=true", c.baseURL, coinID)
	resp, err := c.httpClient.Get(url)
	if err != nil {
		return nil, err	
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	var apiResp ApiResponse
	err = json.NewDecoder(resp.Body).Decode(&apiResp)
	if err != nil {
		return nil, err
	}

	coinData, exists := apiResp[coinID]
	if !exists {
		return nil, fmt.Errorf("coin data not found for ID: %s", coinID)
	}

	return &CoinPrice{
		Name: coinID,
		Usd: coinData.Usd,	
		UsdMarketCap: coinData.UsdMarketCap,
		Usd24hChange: coinData.Usd24hChange,
	}, nil
}

func (c *CoinGeckoClient) FetchPrices(coinIDs []string) (map[string]*CoinPrice, error) {
	// use GetCoinPrice for each coinID and aggregate results, and go routine for each call to GetCoinPrice and use a channel to collect results, and use a wait group to wait for all goroutines to finish before returning the aggregated results.
	waitGroup := sync.WaitGroup{}
	priceChannel := make(chan *CoinPrice, len(coinIDs))
	errorChannel := make(chan error, len(coinIDs))
	for _, id := range coinIDs {
		waitGroup.Add(1)
		go func(coinID string) {
			defer waitGroup.Done()
			price, err := c.GetCoinPrice(coinID)
			if err != nil {
				errorChannel <- err
				return
			}
			priceChannel <- price
		}(id)
	}
	waitGroup.Wait()
	close(priceChannel)
	close(errorChannel)

	prices := make(map[string]*CoinPrice)
	for price := range priceChannel {
		prices[price.Name] = price
	}

	if len(errorChannel) > 0 {
		return prices, <-errorChannel
	}

	return prices, nil
}
	

func main(){
	// need to add a command line interface using cobra to allow users to specify which coins they want to fetch prices for, and also allow users to specify the output format (e.g. json, csv, etc.) and also allow users to specify the output file name if they want to save the results to a file instead of printing to console.

	var coinIDs []string
	var outputFormat string
	var outputFile string

	var rootCmd = &cobra.Command{
		Use:   "coinprice",
		Short: "Fetch cryptocurrency prices from CoinGecko",
		Run: func(cmd *cobra.Command, args []string) {
			client := NewCoinGeckoClient()
			prices, err := client.FetchPrices(coinIDs)
			if err != nil {
				fmt.Printf("Error fetching prices: %v\n", err)
				return
			}
			switch outputFormat {
			case "json":
				jsonData, err := json.MarshalIndent(prices, "", "  ")	
				if err != nil {
					fmt.Printf("Error marshaling to JSON: %v\n", err)
					return
				}
				if outputFile != "" {
					err = os.WriteFile(outputFile, jsonData, 0644)
					if err != nil {
						fmt.Printf("Error writing to file: %v\n", err)
						return
					}
				} else {
					fmt.Println(string(jsonData))
				}		

			case "csv":	
				var csvData string
				csvData += "Name,USD,USD Market Cap,USD 24h Change\n"
				for _, price := range prices {
					csvData += fmt.Sprintf("%s,%.2f,%.2f,%.2f\n", price.Name, price.Usd, price.UsdMarketCap, price.Usd24hChange)
				}
			}
		}

	}

	rootCmd.Flags().StringSliceVarP(&coinIDs, "coins", "c", []string{"bitcoin", "ethereum"}, "Comma-separated list of coin IDs to fetch prices for")
	rootCmd.Flags().StringVarP(&outputFormat, "output-format", "o", "json", "Output format (json or csv)")
	rootCmd.Flags().StringVarP(&outputFile, "output-file", "f", "", "Output file name (optional)")

	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
     
	// Example usage:
	// go run main.go --coins bitcoin,ethereum --output-format json --output-file prices.json
}