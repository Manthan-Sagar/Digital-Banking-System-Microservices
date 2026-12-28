import React, { useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { ArrowLeftRight, Bell, CalendarDays, ChevronDown, CreditCard, Landmark, LayoutGrid,
  Plus, RefreshCw, Search, ArrowUpRight, Wallet } from 'lucide-react'
import '@fontsource-variable/dm-sans'
import './style.css'
import { bank, date, demoAccount, demoContacts, demoHistory, last4, money, title } from './banking'
import { Avatar, Balance, CopyNumber, QuickTransfer, Spending, Status, Transactions, transactionName } from './Overview'
import Dialog from './Dialog'

const pages = { Overview: LayoutGrid, Transactions: ArrowLeftRight, Payments: CreditCard, Accounts: Landmark }
const currentPage = () => Object.keys(pages).find(p => '#' + p.toLowerCase() === location.hash) || 'Overview'
const isPending = t => ['PROCESSING','PENDING','PENDING_VERIFICATION'].includes(t.status)

function App() {
  const [page, setPage] = useState(currentPage)
  const [account, setAccount] = useState(demoAccount)
  const [restoring, setRestoring] = useState(() => Boolean(sessionStorage.getItem('apex.account')))
  const [history, setHistory] = useState(demoHistory)
  const [contacts, setContacts] = useState(demoContacts)
  const [hidden, setHidden] = useState(false)
  const [modal, setModal] = useState(null)
  const [error, setError] = useState('')
  const [refreshing, setRefreshing] = useState(false)
  const [read, setRead] = useState('')
  const [payments, setPayments] = useState([])
  const [revision, setRevision] = useState(0)
  const [query, setQuery] = useState('')
  const [status, setStatus] = useState('All')
  const open = (type, fields = {}) => setModal({ type, ...fields })
  const refresh = () => setRevision(v => v + 1)
  const number = account.accountNumber
  const pending = history.some(isPending)
  const latest = history[0] ? history[0].id + history[0].status : ''
  const photo = account.photo
  const name = account.accountHolderName

  useEffect(() => {
    const navigate = () => {
      setPage(currentPage())
      setQuery('')
      setStatus('All')
      setModal(null)
      window.scrollTo(0, 0)
    }
    window.addEventListener('hashchange', navigate)
    return () => window.removeEventListener('hashchange', navigate)
  }, [])

  function switchAccount(next) {
    setAccount(next)
    setHistory(next.demo ? demoHistory() : [])
    setContacts(next.demo ? demoContacts : [])
    setPayments([])
    setError('')
    setModal(null)
    setRead('')
    setHidden(false)
    setQuery('')
    setStatus('All')
    if (next.demo) sessionStorage.removeItem('apex.account')
    else sessionStorage.setItem('apex.account', next.accountNumber)
    refresh()
  }

  useEffect(() => {
    const saved = sessionStorage.getItem('apex.account')
    if (!saved) return
    let ignore = false
    bank.account(saved).then(a => { if (!ignore) switchAccount(a) })
      .catch(() => { if (!ignore) setError('Could not reopen your account. Showing demo data. Connect again in Accounts.') })
      .finally(() => { if (!ignore) setRestoring(false) })
    return () => { ignore = true }
  }, [])

  useEffect(() => {
    if (account.demo) return
    let stopped = false
    let timer
    async function sync() {
      setRefreshing(true)
      try {
        const [a, rows] = await Promise.all([bank.account(number), bank.history(number)])
        if (stopped) return
        setAccount(a)
        setHistory(rows)
        setContacts(old => [...new Set(rows.map(t => t.receiverAccountNumber))].slice(0,4).map(n =>
          old.find(c => c.number === n) || { number: n, name: n.slice(-4) }))
        setError('')
        if (rows.some(isPending)) {
          timer = setTimeout(sync, rows.some(t => t.status === 'PROCESSING') ? 2000 : 10000)
        }
      } catch (e) {
        if (!stopped) setError(e.message)
      } finally {
        if (!stopped) setRefreshing(false)
      }
    }
    sync()
    return () => { stopped = true; clearTimeout(timer); setRefreshing(false) }
  }, [account.demo, number, revision])

  function updateTransfer(row, contact) {
    setHistory(rows => [row, ...rows.filter(t => t.id !== row.id)])
    if (contact) setContacts(list => [contact, ...list.filter(c => c.number !== contact.number)].slice(0, 4))
    if (account.demo) setAccount({ ...account, balance: Math.round((account.balance - row.amount) * 100) / 100 })
    else refresh()
    open('detail', { id: row.id })
  }

  if (restoring) return <main className="shell"><p className="inline empty" role="status"><RefreshCw className="spin"/>Opening account…</p></main>

  const filtered = history.filter(t => (status === 'All' || t.status === status) &&
    [transactionName(t), t.description, t.receiverAccountNumber, t.referenceNumber, t.id].join(' ').toLowerCase().includes(query.trim().toLowerCase()))

  return <>
    <header><div className="shell header-inner">
      <a className="brand" href="#overview"><img src="/apex.svg" alt=""/>ApexBank</a>
      <nav>{Object.entries(pages).map(([p, Icon]) => <a key={p} href={'#' + p.toLowerCase()}
        aria-current={page === p ? 'page' : undefined}><Icon/>{p}</a>)}</nav>
      <div className="inline user">
        <button className={'bell icon ' + (latest && read !== latest ? 'unread' : '')} aria-label="Notifications"
          onClick={() => {setRead(latest); open('notifications')}}><Bell/></button>
        <button className="inline profile" onClick={() => open('profile')} aria-label="Account menu">
          <Avatar name={name} photo={photo}/>
          <span>{name}<small>{account.demo ? <>Demo<span className="suffix"> account</span></> : last4(number)}</small></span>
          <ChevronDown size={16}/>
        </button>
      </div>
    </div></header>
    <main className="shell">
      <div className="between heading">
        <h1>{page === 'Overview' ? 'Welcome back, ' + name.split(' ')[0] : page}</h1>
        <div className="inline date">
          {!account.demo && <button className="icon" aria-label="Refresh account" onClick={refresh} disabled={refreshing}><RefreshCw className={refreshing ? 'spin' : ''}/></button>}
          <CalendarDays/>{date(new Date(), { weekday:'long', month:'short', day:'numeric', year:'numeric' })}
        </div>
      </div>
      {error && <div role="alert" className="alert between">{error}<button className="link" onClick={() => account.demo ? open('connect') : refresh()}>Retry</button></div>}
      {account.status !== 'ACTIVE' && <p className="alert">Account {title(account.status).toLowerCase()}. Contact the bank for assistance.</p>}
      {page === 'Overview' && <div className="dashboard">
        <Balance account={account} hidden={hidden} onToggle={() => setHidden(!hidden)} open={open}/>
        <QuickTransfer key={number + contacts[0]?.number} {...{account, contacts, open}}/>
        <Transactions rows={history.slice(0,5)} open={open} viewAll={() => location.hash = 'transactions'}/>
        <Spending rows={history} demo={account.demo}/>
      </div>}
      {page === 'Transactions' && <>
        <div className="toolbar">
          <label className="search"><Search/><input type="search" placeholder="Search transactions" value={query} onChange={e => setQuery(e.target.value)}/></label>
          <select value={status} aria-label="Transaction status" onChange={e => setStatus(e.target.value)}>
            {['All','COMPLETED','PROCESSING','PENDING','PENDING_VERIFICATION','FLAGGED','FAILED'].map(v =>
              <option key={v} value={v}>{v === 'All' ? 'All statuses' : title(v)}</option>)}
          </select>
          <button className="btn primary" onClick={() => open('transfer')}><ArrowUpRight/>Send money</button>
        </div>
        {!account.demo && <p>Outgoing transfers for {last4(number)}{pending && ' · Checking pending transfers'}</p>}
        <Transactions rows={filtered} open={open} empty={query || status !== 'All' ? 'No matching transactions.' : ''}/>
      </>}
      {page === 'Accounts' && <div className="dashboard">
        <section className="panel details">
          <div className="between"><h2>{name}</h2><Status value={account.status}/></div>
          <dl>
            <dt>Account number</dt><dd className="inline">{number}<CopyNumber number={number}/></dd>
            <dt>Account type</dt><dd>{title(account.accountType)}</dd>
            <dt>Available balance</dt><dd>{hidden ? 'Hidden' : money(account.balance)}</dd>
            <dt>Daily limit</dt><dd>{money(account.dailyTransactionLimit)}</dd>
            <dt>Email</dt><dd>{account.email}</dd><dt>Phone</dt><dd>{account.phone}</dd>
          </dl>
        </section>
        <section className="panel stack">
          <h2>Manage accounts</h2>
          <p>{account.demo ? 'You’re using a demo account. Connect to the local bank to use your own account.' : 'Switch accounts using a 12-digit account number.'}</p>
          <button className="btn primary" onClick={() => open('connect')}><Wallet/>Connect account</button>
          <button className="btn outline" onClick={() => open('create')}><Plus/>Create account</button>
          {!account.demo && <button className="link" onClick={() => switchAccount(demoAccount)}>Disconnect and return to demo</button>}
        </section>
      </div>}
      {page === 'Payments' && <div className="dashboard">
        <section className="panel">
          <h2>Payment activity</h2>
          <p>Checkout activity for this session. Final payment status is handled by Razorpay and the bank.</p>
          {!payments.length && <p className="empty">No payments in this session.</p>}
          {payments.map(p => <div key={p.id} className="receipt"><div><b>{p.description || 'Payment'}</b><small>{p.id}</small></div>
            <Status value={p.status}/><b>{money(p.amount)}</b></div>)}
        </section>
        <section className="panel stack">
          <h2>Pay with Razorpay</h2><p>{account.demo ? 'Try a simulated payment. No money will move.' : 'Open Razorpay Checkout for a payment linked to ' + last4(number) + '. This does not change your bank balance.'}</p>
          <button className="btn primary" onClick={() => open('pay')}><CreditCard/>Make payment</button>
        </section>
      </div>}
    </main>
    {modal && <Dialog key={modal.type} {...{modal, account, history, contacts, switchAccount, updateTransfer, open, refresh}}
      onPayment={p => setPayments(old => [p, ...old.filter(item => item.id !== p.id)])} close={() => setModal(null)}/>}
  </>
}

createRoot(document.getElementById('root')).render(<App/>)
