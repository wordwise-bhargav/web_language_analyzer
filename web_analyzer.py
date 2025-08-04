import os
import ray
import json
import asyncio
import argparse
import threading
from nt import cpu_count
from datetime import datetime
from ray.util.queue import Queue
from fetch_crawl_urls import UrlCrawler
from fetch_sitemap_urls import SitemapAnalyzer
from sitemap_urls_crawler import RayAsyncScraper
from language_analyzer import run_language_analysis

# Initialize ray (Configure to use all available CPUs)
ray.init(num_cpus=None)

# Initialize the ray queue
data_queue = Queue()

# Helper function to write data to JSON file
def write_to_json(name: str, urls: list, type: str) -> None:
    lower_name = name.lower().replace(" ", "_")
    with open(f"outputs/{lower_name}_{type}_urls.json", "w", encoding="utf-8") as f:
        json.dump(urls, f, indent=2, ensure_ascii=False)
        print(f"Saved URLs to {lower_name}_{type}_urls.json")

# Main execution function
def start_analysis(brand_name:str, url:str, max_pages: int | None = None):
    try:
        name = brand_name.lower().replace(" ", "_")
        stream_output_path = f"outputs/{name}_site_data.jsonl"
        stream_error_path = f"outputs/{name}_errors.jsonl"
        analysis_output_path = f"outputs/{name}_language_analysis.json"

        # Ensure output directory exists
        os.makedirs("outputs", exist_ok=True)

        # Print the start time
        print(f"--- Start time: {datetime.now().strftime('%H:%M:%S')} ---\n")

        # Start analysis from sitemap scraping
        with SitemapAnalyzer(url, max_workers=5) as analyzer:
            urls, success = analyzer.get_all_urls()

            # If `sitemap` URls success then continue with analysis
            if success:
                print(f"\nCollected {len(urls)} URLs for analysis")
                write_to_json(name, list(urls), "sitemap")

                scraper = RayAsyncScraper(
                    urls=list(urls),
                    output_file=stream_output_path,
                    error_file=stream_error_path,
                    batch_size=20,
                )
                asyncio.run(scraper.scrape())

            # If `sitemap` URls failed then start crawling for links
            # then proceed to analysis
            else:
                print(f"Sitemap ineffective. Crawling {url} for links.")
                with UrlCrawler(url, stream_output_path) as scraper:
                    num_pages = int(max_pages) if max_pages else None
                    scraped_links = scraper.scrape_all_links(num_pages)
                    print(f"\nCollected {len(scraped_links)} URLs for analysis")
                    write_to_json(name, list(scraped_links), "crawled")

        # Run languages analysis
        results = asyncio.run(run_language_analysis(
            stream_output_path,
            analysis_output_path
        ))

        # Print the exit time
        print(f"\n--- End time: {datetime.now().strftime('%H:%M:%S')} ---")
        return results

    # Show message if keyboard interuption
    except KeyboardInterrupt:
        print("\nCrawling interrupted by user.")
        return {}

    # Show error message on any error catched
    except Exception as e:
        print(f"An error occurred: {e}")
        return {}

    # Shutdown the ray instance
    finally:
        ray.shutdown()
