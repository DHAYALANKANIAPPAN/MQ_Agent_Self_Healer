import { chromium } from 'playwright';

const MQ_CONSOLE_URL = process.env.MQ_CONSOLE_URL || 'https://localhost:9443/ibmmq/console/';
const MQ_USER = process.env.MQ_ADMIN_USER || 'admin';
const MQ_PASSWORD = process.env.MQ_ADMIN_PASSWORD || 'passw0rd';

const GRAFANA_URL = process.env.GRAFANA_URL || 'http://localhost:3000';
const GRAFANA_USER = process.env.GRAFANA_USER || 'admin';
const GRAFANA_PASSWORD = process.env.GRAFANA_PASSWORD || 'admin';

async function verifyMQConsole(context) {
  const page = await context.newPage();
  console.log(`Opening IBM MQ Web Console: ${MQ_CONSOLE_URL}`);
  await page.goto(MQ_CONSOLE_URL, { waitUntil: 'domcontentloaded', timeout: 30000 });

  const userInput = page.locator('input[name="username"], input[name="j_username"], #username, input[type="text"]').first();
  await userInput.waitFor({ state: 'visible', timeout: 20000 });
  await userInput.fill(MQ_USER);

  const passInput = page.locator('input[name="password"], input[name="j_password"], #password, input[type="password"]').first();
  await passInput.fill(MQ_PASSWORD);

  const submitBtn = page.locator('button[type="submit"], input[type="submit"], button:has-text("Log in"), button:has-text("Sign in")').first();
  await submitBtn.click();

  // Wait for IBM MQ Console SPA spinner to clear and home/manage content to render
  await page.waitForFunction(
    () => document.body.innerText.includes('Manage QM1') || document.body.innerText.includes('APP.PAYMENTS.IN'),
    { timeout: 45000 }
  );

  await page.goto(`${MQ_CONSOLE_URL.replace(/\/$/, '')}/#/manage/qmgr/QM1/queues`, {
    waitUntil: 'domcontentloaded',
    timeout: 30000,
  });

  await page.waitForFunction(
    () => document.body.innerText.includes('APP.PAYMENTS.IN') || document.body.innerText.includes('DEV.QUEUE.1'),
    { timeout: 30000 }
  );

  // Filter for APP.PAYMENTS.IN if a search/filter box is present
  const filterInput = page.locator('input[type="search"], input[placeholder*="Filter"], input[placeholder*="Search"], input[aria-label*="Search"]').first();
  if (await filterInput.isVisible({ timeout: 5000 }).catch(() => false)) {
    await filterInput.fill('APP.PAYMENTS.IN');
    await page.waitForTimeout(1500);
  } else {
    await page.waitForTimeout(1500);
  }

  const queueVisible = await page.locator('text=APP.PAYMENTS.IN').first().isVisible({ timeout: 10000 }).catch(() => false);
  console.log(`MQ Console APP.PAYMENTS.IN visible: ${queueVisible}`);

  await page.screenshot({ path: 'mq_console_proof.png', fullPage: true });
  console.log('Saved mq_console_proof.png');
  await page.close();
}

async function verifyGrafana(context) {
  const page = await context.newPage();
  console.log(`Opening Grafana: ${GRAFANA_URL}/explore`);
  await page.goto(`${GRAFANA_URL}/explore`, { waitUntil: 'domcontentloaded', timeout: 30000 });

  if (page.url().includes('/login')) {
    console.log(`Logging into Grafana as ${GRAFANA_USER}...`);
    const userInput = page.locator('input[name="user"]').first();
    await userInput.waitFor({ state: 'visible', timeout: 15000 });
    await userInput.fill(GRAFANA_USER);

    const passInput = page.locator('input[name="password"]').first();
    await passInput.fill(GRAFANA_PASSWORD);

    await page.locator('button[type="submit"]').first().click();
    await page.waitForFunction(
      () =>
        !window.location.pathname.includes('/login') ||
        document.body.innerText.includes('Update your password') ||
        document.body.innerText.includes('Invalid username or password'),
      { timeout: 15000 }
    );

    const skipBtn = page.locator('button:has-text("Skip")').first();
    if (await skipBtn.isVisible({ timeout: 2000 }).catch(() => false)) {
      await skipBtn.click();
      await page.waitForFunction(() => !window.location.pathname.includes('/login'), { timeout: 15000 });
    }

    if (page.url().includes('/login')) {
      throw new Error(`Grafana login rejected credentials for user "${GRAFANA_USER}" (remember to single-quote passwords containing "$")`);
    }
  }

  await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {});

  // Verify Prometheus & Loki datasources exist
  const datasources = await page.evaluate(async () => {
    const res = await fetch('/api/datasources');
    if (!res.ok) return [];
    return res.json();
  });

  const promDS = datasources.find((d) => d.type === 'prometheus');
  const lokiDS = datasources.find((d) => d.type === 'loki');
  console.log(`Grafana datasources -> Prometheus: ${promDS?.uid || 'not found'}, Loki: ${lokiDS?.uid || 'not found'}`);

  const dashboardUrl = `${GRAFANA_URL}/d/ibmmq-loadtest/ibm-mq-load-test-and-oom-observability?from=now-1h&to=now`;
  await page.goto(dashboardUrl, { waitUntil: 'domcontentloaded', timeout: 30000 });
  await page.waitForTimeout(3000);
  await page.waitForFunction(
    () => !Array.from(document.querySelectorAll('button')).some((b) => b.innerText.includes('Cancel')),
    { timeout: 20000 }
  ).catch(() => {});
  await page.waitForLoadState('networkidle', { timeout: 15000 }).catch(() => {});
  await page.waitForTimeout(1500);

  await page.screenshot({ path: 'grafana_proof.png', fullPage: true });
  console.log('Saved grafana_proof.png');
  await page.close();
}

async function main() {
  const browser = await chromium.launch({ headless: true });
  try {
    const context = await browser.newContext({
      ignoreHTTPSErrors: true,
      viewport: { width: 1920, height: 1400 },
    });
    await verifyMQConsole(context);
    await verifyGrafana(context);
  } finally {
    await browser.close();
  }
}

main().catch((err) => {
  console.error('Verification failed:', err);
  process.exit(1);
});
