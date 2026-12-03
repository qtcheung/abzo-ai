from playwright.sync_api import sync_playwright

urls = [
    "https://panerabread.com",
    "https://allmenus.com",
]

with sync_playwright() as p:
    browser = p.chromium.launch(
        headless=True,
        args=["--disable-blink-features=AutomationControlled"],
    )
    context = browser.new_context(
        user_agent="Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
    page = context.new_page()

    for url in urls:
        print(f"--- Testing: {url} ---")
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=15000)
            page.wait_for_timeout(3000)
            text = page.inner_text("body")
            print(f"Chars: {len(text)}")
            print(text[:600], "\n")
        except Exception as e:
            print(f"Failed: {e}\n")

    browser.close()

