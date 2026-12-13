import { chromium } from "playwright";

const page_url = "file://" + process.cwd() + "/docs/landing/index.html";
const widths = [320, 390, 768, 1280];

const browser = await chromium.launch();
const bad = [];
for (const width of widths) {
	const page = await browser.newPage({ viewport: { width, height: 800 } });
	const movies = [];
	page.on("request", request => {
		if (request.url().endsWith(".mp4")) movies.push(request.url());
	});
	await page.goto(page_url);
	for (const lang of ["en", "zh-CN"]) {
		if (lang !== "en") await page.locator(`button[data-lang="${lang}"]`).click();
		await page.locator(`html[lang="${lang}"] #play-demo`).waitFor();
		const metrics = await page.evaluate(() => ({
			scroll: document.documentElement.scrollWidth,
			inner: document.documentElement.clientWidth,
			poster: document.querySelector("#demo video").poster,
		}));
		if (metrics.scroll > metrics.inner) {
			bad.push(`${width}px ${lang}: scrollWidth ${metrics.scroll} > clientWidth ${metrics.inner}`);
		}
		if (!metrics.poster.endsWith(`/media/binlogviz-${lang}.jpg`) || movies.length) {
			bad.push(`${width}px ${lang}: expected only the localized poster before play`);
		}
	}
	// CI Chromium may lack H.264. Check the selected file at the network boundary.
	const firstMovie = page.waitForRequest(/\.mp4$/);
	await page.locator("#play-demo").press("Enter");
	const expected = `/media/binlogviz-zh-CN${width <= 720 ? "-720p" : ""}.mp4`;
	if (!(await firstMovie).url().endsWith(expected)) {
		bad.push(`${width}px: expected ${expected} on play`);
	}
	await page.close();
}
await browser.close();

if (bad.length > 0) {
	console.error("landing page checks failed:\n" + bad.join("\n"));
	process.exit(1);
}
console.log(`landing layout and demo checks passed at ${widths.join("/")}px`);
