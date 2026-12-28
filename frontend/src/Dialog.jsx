import React, { useEffect, useRef, useState } from 'react'
import { ArrowUpRight, CheckCircle2, CreditCard, Landmark, Plus, RefreshCw, Wallet, X } from 'lucide-react'
import { bank, date, demoAccount, last4, loadCheckout, money, title } from './banking'
import { Amount, Status, transactionName } from './Overview'

const headings = {
  connect: 'Connect account', create: 'Create account', profile: 'Your account',
  transfer: 'Send money', review: 'Review transfer', detail: 'Transaction details',
  pay: 'Make payment', notifications: 'Notifications', receipt: 'Payment details',
}

function AccountNumber({ initial, list }) {
  return <input autoComplete="off" name="number" defaultValue={initial} inputMode="numeric" pattern="[0-9]{12}"
    title="Enter a 12-digit account number" maxLength={12} required placeholder="12-digit account number" list={list}/>
}

function Note() {
  return <label>Note (optional)<input name="description" placeholder="What’s this for?" maxLength="150"/></label>
}

export default function Dialog({ modal, account, history, contacts, open, close, updateTransfer, switchAccount, refresh, onPayment }) {
  const ref = useRef(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const { type, contact, amount, description, id } = modal
  const { demo, accountNumber, accountHolderName, status } = account
  const row = history.find(t => t.id === id)
  const disabled = status !== 'ACTIVE'
  const live = !demo
  useEffect(() => {
    const dialog = ref.current
    dialog.showModal()
    return () => dialog.close()
  }, [])

  async function pay(value, note) {
    if (demo) {
      const payment = { id: 'DEMO-' + Date.now(), amount: value, description: note, status: 'SIMULATED' }
      onPayment(payment)
      open('receipt', payment)
      return
    }
    await loadCheckout()
    const order = await bank.payment({ accountNumber, amount: value, description: note })
    const payment = { id: order.razorpayOrderId, amount: order.amount, description: note, status: 'CREATED' }
    onPayment(payment)
    let finished = false
    const checkout = new window.Razorpay({
      key: order.razorpayKeyId, order_id: order.razorpayOrderId,
      amount: Math.round(order.amount * 100), currency: order.currency,
      name: 'ApexBank', description: note || 'Online payment',
      prefill: { name: accountHolderName, email: account.email, contact: account.phone },
      theme: { color: '#4859ed' },
      handler(result) {
        finished = true
        const receipt = { ...payment, status: 'SUBMITTED', reference: result.razorpay_payment_id }
        onPayment(receipt)
        open('receipt', receipt)
      },
      modal: { ondismiss() { if (!finished) onPayment({ ...payment, status: 'DISMISSED' }) } },
    })
    checkout.on('payment.failed', () => {
      finished = true
      onPayment({ ...payment, status: 'FAILED' })
    })
    checkout.open()
    close()
  }

  async function submit(event) {
    event.preventDefault()
    if (busy) return
    const data = Object.fromEntries(new FormData(event.currentTarget))
    const value = Number(data.amount)
    const note = data.description?.trim()
    setBusy(true)
    setError('')
    try {
      if (type === 'connect') {
        switchAccount(await bank.account(data.number))
      } else if (type === 'create') {
        const { amount, ...fields } = data
        const created = await bank.create({ ...fields, initialDeposit: value })
        switchAccount(created)
        location.hash = 'accounts'
      } else if (type === 'transfer') {
        if (accountNumber === data.number) throw new Error('Choose a different recipient account.')
        const other = live ? await bank.account(data.number) : null
        if (other && other.status !== 'ACTIVE') throw new Error('This recipient’s account is inactive.')
        const name = other?.accountHolderName || contacts.find(c => c.number === data.number)?.name || 'Demo recipient'
        const recipient = contacts.find(c => c.number === data.number) || {}
        open('review', { amount: value, description: note, contact: { ...recipient, name, number: data.number } })
      } else if (type === 'review') {
        const fields = { senderAccountNumber: accountNumber, receiverAccountNumber: contact.number, amount, description }
        const result = live ? await bank.transfer(fields) : {
          ...fields, id: 'DEMO-' + Date.now(), name: contact.name, photo: contact.photo,
          description: description || 'Money sent', status: 'COMPLETED', createdAt: new Date().toISOString(),
        }
        updateTransfer(result, contact)
      } else if (type === 'detail' && row?.status === 'PENDING_VERIFICATION') {
        const latest = await bank.transaction(id)
        if (latest.status !== 'PENDING_VERIFICATION') {
          refresh()
          throw new Error('Verification is no longer pending. Refresh your activity.')
        }
        updateTransfer(await bank.verify(id, data.otp))
      } else if (type === 'pay') {
        await pay(value, note)
      }
    } catch (e) {
      setError(e.message)
      if (type === 'review' || type === 'detail') refresh()
    } finally { setBusy(false) }
  }

  const button = (label, blocked = false) => <button className="btn primary" disabled={busy || blocked}>
    {busy ? 'Please wait…' : label}
  </button>

  return <dialog ref={ref} aria-labelledby="modal-title" onCancel={e => busy ? e.preventDefault() : close()}
    onClick={e => { if (e.target === ref.current && !busy) close() }}>
    <div className="modal">
      <div className="between"><h2 id="modal-title">{headings[type]}</h2>
        <button className="icon" aria-label="Close" disabled={busy} onClick={close}><X/></button>
      </div>
      <form onSubmit={submit} className="stack">
        {type === 'profile' && <>
          <p>{accountHolderName} · {demo ? 'Demo account' : title(account.accountType)} {last4(accountNumber)}</p>
          <a className="btn outline" href="#accounts" onClick={close}><Landmark/>Account details</a>
          <button type="button" className="btn primary" onClick={() => open('connect')}><Wallet/>Connect account</button>
          <button type="button" className="btn outline" onClick={() => open('create')}><Plus/>Create account</button>
          {live && <button type="button" className="link" onClick={() => switchAccount(demoAccount)}>Return to demo</button>}
        </>}
        {type === 'connect' && <>
          <p>Use your account number from the local ApexBank server.</p>
          <label>Account number<AccountNumber/></label>
          {button('Connect account')}
          <button type="button" className="link" onClick={() => open('create')}>Create a new account</button>
        </>}
        {type === 'create' && <>
          <p>This creates an account on your local bank server.</p>
          <label>Full name<input name="accountHolderName" autoComplete="name" required pattern=".*\S.*" maxLength="100"/></label>
          <label>Email<input name="email" autoComplete="email" type="email" required/></label>
          <label>Phone<input name="phone" type="tel" autoComplete="tel" required pattern="[+]?[0-9 ]{7,17}"/></label>
          <label>Account type<select name="accountType">{['SAVINGS','CURRENT','FIXED_DEPOSIT'].map(t =>
            <option key={t} value={t}>{title(t)}</option>)}</select></label>
          <label>Initial deposit<Amount label="Initial deposit"/></label>
          {button('Create account')}
        </>}
        {type === 'transfer' && <>
          <p>{demo ? 'Demo transfer · No money will move.' : 'From ' + last4(accountNumber)}</p>
          <label>Recipient account number<AccountNumber initial={contact?.number} list="recipients"/></label>
          <datalist id="recipients">{contacts.map(c => <option key={c.number} value={c.number}>{c.name}</option>)}</datalist>
          <label>Amount<Amount initial={amount} max={account.balance}/></label>
          <Note/>{button('Review transfer', disabled)}
        </>}
        {type === 'review' && <>
          <p>{demo ? 'Simulated transfer' : 'Check the recipient and amount before sending.'}</p>
          <dl><dt>Recipient</dt><dd>{contact.name}</dd><dt>Account</dt><dd>{contact.number}</dd>
            <dt>Amount</dt><dd>{money(amount)}</dd>{description && <><dt>Note</dt><dd>{description}</dd></>}</dl>
          {button('Send ' + money(amount), disabled || !!error)}
        </>}
        {type === 'detail' && row && <>
          <div className="between"><h2>{money(row.amount)}</h2><Status value={row.status}/></div>
          <dl><dt>{row.incoming ? 'From' : 'To'}</dt><dd>{row.name || row.receiverAccountNumber}</dd>
            <dt>Date</dt><dd>{date(row.createdAt, {dateStyle:'medium'})}</dd>
            {row.description && <><dt>Note</dt><dd>{row.description}</dd></>}
            <dt>Reference</dt><dd>{row.referenceNumber || row.id}</dd></dl>
          {row.failureReason && <p>{row.failureReason}</p>}
          {row.status === 'PENDING_VERIFICATION' && <>
            <p>Enter the six-digit OTP from the notification service log. An incorrect code blocks your account and triggers a refund.</p>
            <label>Verification code<input name="otp" required inputMode="numeric" autoComplete="one-time-code" pattern="[0-9]{6}" maxLength="6"/></label>
            {button('Verify transfer')}
          </>}
          {['PENDING','PROCESSING'].includes(row.status) && <p className="inline"><RefreshCw className="spin"/>Checking transfer status…</p>}
          {row.status === 'COMPLETED' && !row.incoming && <button className="btn outline" type="button"
            onClick={() => open('transfer', { contact: { number: row.receiverAccountNumber } })}><ArrowUpRight/>Send again</button>}
        </>}
        {type === 'pay' && <>
          <p>{demo ? 'Try checkout in demo mode. No payment will be taken.' : 'Pay via Razorpay for account ' + last4(accountNumber) + '. This does not add funds to the account.'}</p>
          <label>Amount<Amount max={21474836.47}/></label><Note/>
          {button(demo ? 'Simulate payment' : 'Continue to Razorpay', disabled)}
        </>}
        {type === 'receipt' && <>
          <div className="inline"><CheckCircle2/>{demo ? 'Payment simulated' : 'Submitted to Razorpay'}</div>
          <dl><dt>Amount</dt><dd>{money(amount)}</dd><dt>Order</dt><dd>{id}</dd>
            {modal.reference && <><dt>Payment ID</dt><dd>{modal.reference}</dd></>}</dl>
          {live && <p>Final confirmation depends on the bank receiving Razorpay’s webhook.</p>}
          <a className="btn primary" href="#payments" onClick={close}><CreditCard/>View payments</a>
        </>}
        {type === 'notifications' && <>
          {!history.length && <p>No recent transfers.</p>}
          {history.slice(0,5).map(t => <button className="between notice" key={t.id} type="button" onClick={() => open('detail', { id: t.id })}>
            <span>{transactionName(t)}<small>{money(t.amount)}</small></span><Status value={t.status}/>
          </button>)}
        </>}
        {error && <div className="alert" role="alert">{error}</div>}
      </form>
    </div>
  </dialog>
}
