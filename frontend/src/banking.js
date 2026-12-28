export const money = value => new Intl.NumberFormat('en-IN', {
  style: 'currency', currency: 'INR', minimumFractionDigits: 2,
}).format(value)

export const title = text => text.toLowerCase().replaceAll('_', ' ').replace(/\b\w/g, c => c.toUpperCase())
export const last4 = number => '•••• ' + number.slice(-4)
export const date = (value, options) => new Date(value).toLocaleDateString('en-IN', options)
export const day = (offset = 0) => {
  const d = new Date()
  d.setHours(0, 0, 0, 0)
  d.setDate(d.getDate() + offset)
  return d
}

export const demoAccount = {
  accountNumber: '103245674821', accountHolderName: 'Aarav Mehta', photo: 'men86',
  accountType: 'SAVINGS', balance: 124850.00, status: 'ACTIVE', dailyTransactionLimit: 100000,
  email: 'aarav@example.com', phone: '+91 00000 04821', demo: true,
}

export const demoContacts = [
  ['Priya Shah', 'women26'], ['Rahul Jain', 'men32'], ['Sara Khan', 'women68'], ['Kabir Singh', 'men52'],
].map(([name, photo], i) => ({ name, photo, number: String(310040000021 + i * 327) }))

export function demoHistory() {
  const rows = [
    [0, 'Spotify Premium', 'Subscription', 119, 'spotify'],
    [0, 'Priya Shah', 'Money received', 2500, 'women26', true],
    [1, 'Amazon India', 'Shopping', 3499, 'amazon'],
    [1, 'Rahul Jain', 'Money sent', 1200, 'men32'],
    [2, 'Netflix', 'Entertainment', 649, 'netflix'],
    [2, 'Uber', 'Transport', 585, 'uber'],
    [3, 'Kabir Singh', 'Money sent', 3200, 'men52'],
    [4, 'Sara Khan', 'Money sent', 1750, 'women68'],
    [5, 'Rent', 'Housing', 3850],
    [6, 'Uber', 'Transport', 1350, 'uber'],
    [7, 'Amazon India', 'Shopping', 2450, 'amazon'],
    [9, 'Rahul Jain', 'Money sent', 5200, 'men32'],
    [11, 'Priya Shah', 'Money sent', 4370, 'women26'],
    [12, 'Rent', 'Housing', 5010],
    [15, 'Uber', 'Transport', 600, 'uber'],
    [20, 'Kabir Singh', 'Money sent', 4450, 'men52'],
    [26, 'Amazon India', 'Shopping', 3240, 'amazon'],
  ]
  return rows.map(([days, name, description, amount, photo, incoming], i) => {
    const created = day(-days)
    created.setHours(days ? 16 - i % 7 : Math.max(0, new Date().getHours() - i - 1), 0)
    const other = demoContacts.find(c => c.name === name)?.number || String(908401230000 + i)
    return {
      name, photo, description, amount, incoming, createdAt: created.toISOString(),
      id: 'DEMO-' + (94621 - i), status: 'COMPLETED',
      senderAccountNumber: incoming ? other : demoAccount.accountNumber,
      receiverAccountNumber: incoming ? demoAccount.accountNumber : other,
    }
  })
}

async function request(path, method = 'GET', body) {
  let response
  try {
    response = await fetch('/api/v1/' + path, {
      method, signal: AbortSignal.timeout(15000),
      headers: body ? { 'Content-Type': 'application/json' } : {},
      body: body && JSON.stringify(body),
    })
  } catch {
    throw new Error(method === 'GET' ? 'Cannot reach ApexBank. Check your connection.' :
      'No response from ApexBank. Check your activity before trying again.')
  }
  const data = await response.json().catch(() => null)
  if (response.status === 429) throw new Error('Too many requests. Try again in a few seconds.')
  if (response.status >= 500 || !data) {
    throw new Error('Bank service unavailable. Check the gateway and services.' +
      (method === 'POST' ? ' Check your activity before retrying.' : ''))
  }
  if (!response.ok) throw new Error(data.message || data.error || 'Request failed.')
  return data
}

export const bank = {
  account: number => request('accounts/' + number),
  create: fields => request('accounts', 'POST', fields),
  history: number => request('transactions/account/' + number),
  transaction: id => request('transactions/' + encodeURIComponent(id)),
  transfer: fields => request('transactions/transfer', 'POST', fields),
  verify: (id, otp) => request('transactions/' + encodeURIComponent(id) + '/verify?otp=' + otp, 'POST'),
  payment: fields => request('payments/create-order', 'POST', fields),
}

export function loadCheckout() {
  if (window.Razorpay) return Promise.resolve()
  return new Promise((resolve, reject) => {
    const script = document.createElement('script')
    script.src = 'https://checkout.razorpay.com/v1/checkout.js'
    script.onload = resolve
    script.onerror = () => reject(new Error('Razorpay could not load. Check your connection.'))
    document.head.append(script)
  })
}
