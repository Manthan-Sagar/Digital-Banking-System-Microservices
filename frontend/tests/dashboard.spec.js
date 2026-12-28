import { test, expect } from '@playwright/test'

const button = (page, name) => page.getByRole('button', { name, exact:true })

test('demo transfer updates balance, activity and spending without banking requests', async ({page}) => {
  const requests = []
  page.on('request', r => { if (r.url().includes('/api/')) requests.push(r.url()) })
  await page.goto('/')
  await button(page, 'Hide balance').click()
  await expect(page.getByText('₹1,24,850.00')).toHaveCount(0)
  await button(page, 'Show balance').click()
  await button(page, 'Sara').click()
  await page.getByLabel('Quick transfer amount').fill('50.25')
  await button(page, 'Send').click()
  await button(page, 'Review transfer').click()
  await expect(page.getByRole('dialog')).toContainText('Sara Khan')
  await button(page, 'Send ₹50.25').click()
  await expect(page.getByRole('dialog')).toContainText('Completed')
  await page.keyboard.press('Escape')
  await expect(page.getByText('₹1,24,799.75')).toBeVisible()
  await expect(page.getByText('₹16,252.25')).toBeVisible()
  await page.getByLabel('Spending period').selectOption('30')
  await expect(page.locator('.bar')).toHaveCount(6)
  await button(page, 'View all').click()
  await page.getByPlaceholder('Search transactions').fill('Sara')
  await expect(page.locator('.row').first()).toContainText('50.25')
  await page.getByLabel('Transaction status').selectOption('FAILED')
  await expect(page.getByText('No matching transactions.')).toBeVisible()
  expect(requests).toHaveLength(0)
})

test('mobile checkout stays simulated and all pages fit', async ({page}) => {
  await page.setViewportSize({width:360,height:760})
  await page.goto('/')
  await button(page, 'Make payment').click()
  await page.getByRole('spinbutton', { name:'Amount', exact:true }).fill('150')
  await button(page, 'Simulate payment').click()
  await button(page,'Close').click()
  for (const name of ['Payments','Transactions','Accounts','Overview']) {
    await page.getByRole('link',{name,exact:true}).click()
    await expect(page.locator('nav a[aria-current]')).toHaveText(name)
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(360)
    if (name === 'Payments') await expect(page.getByText('Simulated',{exact:true})).toBeVisible()
  }
})

test('connection errors leave demo data intact', async ({page}) => {
  await page.route('**/api/v1/accounts/*', r => r.fulfill({status:404,json:{message:'Account not found'}}))
  await page.goto('/#accounts')
  await button(page,'Connect account').click()
  await page.getByRole('textbox',{ name:'Account number', exact:true }).fill('888888888888')
  await page.getByRole('dialog').getByRole('button',{name:'Connect account'}).click()
  await expect(page.getByRole('alert')).toHaveText('Account not found')
  await page.keyboard.press('Escape')
  await expect(page.getByText('Aarav Mehta',{exact:true}).first()).toBeVisible()
})

test('Razorpay order uses the connected account and never fakes a webhook', async ({page}) => {
  const account = { accountHolderName:'Test User', accountNumber:'888888888888', status:'ACTIVE',
    accountType:'SAVINGS', balance:9000, dailyTransactionLimit:100000 }
  await page.route('**/api/v1/accounts/*', r => r.fulfill({json:account}))
  await page.route('**/api/v1/transactions/account/*', r => r.fulfill({json:[]}))
  const calls = []
  await page.route('**/api/v1/payments/*', r => {
    calls.push([new URL(r.request().url()).pathname, r.request().postDataJSON()])
    return r.fulfill({json:{razorpayKeyId:'test',razorpayOrderId:'order_123',amount:49.95,currency:'INR'}})
  })
  await page.addInitScript(() => {
    window.Razorpay = class {
      constructor(options) { window.options = options }
      on() {}
      open() { setTimeout(() => window.options.handler({razorpay_payment_id:'pay_123'}),50) }
    }
  })
  await page.goto('/')
  await button(page,'Account menu').click()
  await button(page,'Connect account').click()
  await page.getByRole('textbox',{ name:'Account number', exact:true }).fill(account.accountNumber)
  await button(page,'Connect account').click()
  await expect(page.getByRole('heading',{name:'Welcome back, Test'})).toBeVisible()
  await button(page,'Make payment').click()
  await page.getByRole('dialog').getByLabel('Amount').fill('49.95')
  await button(page,'Continue to Razorpay').click()
  await expect(page.getByText('pay_123')).toBeVisible()
  expect(await page.evaluate(() => window.options.amount)).toBe(4995)
  expect(calls).toEqual([['/api/v1/payments/create-order', {accountNumber:account.accountNumber, amount:49.95, description:''}]])
})
