import React, { useState } from 'react'
import { ArrowDownLeft, ArrowRight, ArrowUpRight, Check, ChevronDown, Copy, CreditCard,
  Eye, EyeOff, Landmark, Plus, Send, TrendingDown, TrendingUp } from 'lucide-react'
import { date, day, last4, money, title } from './banking'

export function Avatar({ photo, name }) {
  if (photo === 'spotify') return <svg className="avatar" viewBox="0 0 40 40" aria-hidden="true">
    <circle cx="20" cy="20" r="20" fill="#1ed760"/>
    <g stroke="#121513" fill="none" strokeLinecap="round">
      <path d="M8.5 14Q20 10 32 16" strokeWidth="3.4"/>
      <path d="M10 20Q21 17 30 22" strokeWidth="2.9"/>
      <path d="M11.5 25.8Q20 23 28 27" strokeWidth="2.4"/>
    </g>
  </svg>
  if (photo === 'amazon') return <span className="avatar amazon">a<svg viewBox="0 0 30 9">
    <path fill="#ffa624" d="M1 1Q15 9 26 2Q16 13 1 1M22 1Q26 -1 29 1Q29 5 26 7L27 2Z"/>
  </svg></span>
  if (photo === 'netflix' || photo === 'uber') return <span className={'avatar ' + photo}>{name === 'Netflix' ? 'N' : 'Uber'}</span>
  if (photo) return <img className="avatar" alt="" src={'/' + photo + '.jpg'} />
  return <span className="avatar">{name ? name.trim().split(/\s+/).slice(0, 2).map(w => w[0]).join('').toUpperCase() : <Landmark size={19}/>}</span>
}

export function CopyNumber({ number }) {
  const [copied, setCopied] = useState(false)
  return <button className="icon" aria-label="Copy account number" title={copied ? 'Copied' : 'Copy account number'}
    onClick={async () => {
      try { await navigator.clipboard.writeText(number) }
      catch { window.prompt('Copy account number', number); return }
      setCopied(true)
      setTimeout(() => setCopied(false), 1800)
    }}>{copied ? <Check/> : <Copy/>}</button>
}

export function Balance({ account, open, hidden, onToggle }) {
  return <section className="balance">
    <div className="inline balance-label">Available balance
      <button className="icon" onClick={onToggle} aria-label={hidden ? 'Show balance' : 'Hide balance'}>
        {hidden ? <EyeOff/> : <Eye/>}
      </button>
    </div>
    <strong className="balance-value">{hidden ? '₹••••••' : money(account.balance)}</strong>
    <div className="inline account-number">{title(account.accountType)} {account.accountType !== 'FIXED_DEPOSIT' && 'Account'}
      <span>{last4(account.accountNumber)}</span><CopyNumber number={account.accountNumber}/>
    </div>
    <div className="inline actions">
      <button className="btn white" onClick={() => open('transfer')}><ArrowUpRight/>Send money</button>
      <button className="btn glass" onClick={() => open('pay')}><CreditCard/>Make payment</button>
    </div>
  </section>
}

export function Amount({ initial, label = 'Amount', max, placeholder = '0.00' }) {
  return <span className="amount-field"><span>₹</span>
    <input type="number" name="amount" min="0.01" required step="0.01" max={max}
      defaultValue={initial} placeholder={placeholder} aria-label={label} inputMode="decimal"/>
  </span>
}

export function QuickTransfer({ contacts, open, account }) {
  const [selected, select] = useState(0)
  const contact = contacts[selected]
  return <section className="panel quick">
    <h2>Quick transfer</h2>
    <div className="contacts">
      {contacts.map((c, i) => <button key={c.number} title={c.name + ' ' + last4(c.number)}
        aria-pressed={selected === i} onClick={() => select(i)}>
        <span className="ring"><Avatar {...c}/>{selected === i && <i><Check size={10}/></i>}</span>
        <span>{c.name.split(' ')[0]}</span>
      </button>)}
      <button onClick={() => open('transfer')}><span className="add"><Plus/></span>New</button>
      {!contacts.length && <p>Send money to an account to add it to your recent recipients.</p>}
    </div>
    <form className="inline" onSubmit={e => {
      e.preventDefault()
      const amount = e.currentTarget.elements.amount.value
      open('transfer', { contact, amount })
    }}>
      <Amount label="Quick transfer amount" max={account.balance} placeholder="Enter amount"/>
      <button className="btn primary">Send <Send size={17}/></button>
    </form>
  </section>
}

export function Status({ value }) {
  return <span className={'status ' + value}>{value === 'PENDING_VERIFICATION' ? 'Verify OTP' : title(value)}</span>
}

export function transactionName(row) {
  return row.name || row.description || 'Transfer to ' + last4(row.receiverAccountNumber)
}

export function Transactions({ rows, open, viewAll, empty }) {
  return <section className="panel transactions">
    {viewAll && <div className="between"><h2>Recent transactions</h2>
      <button className="link" onClick={viewAll}>View all <ArrowRight size={16}/></button></div>}
    {!rows.length && <p className="empty">{empty || 'No outgoing transfers yet.'}</p>}
    {rows.map(row => {
      const d = new Date(row.createdAt)
      const when = d >= day() ? 'Today' : d >= day(-1) ? 'Yesterday' : date(d, { day: 'numeric', month: 'short', year: 'numeric' })
      return <button className="row" key={row.id} onClick={() => open('detail', { id: row.id })}>
        <span className="person">
          {row.photo ? <Avatar name={row.name} photo={row.photo}/> : <span className="avatar">{row.incoming ? <ArrowDownLeft/> : <ArrowUpRight/>}</span>}
          <span><b>{transactionName(row)}</b><small>{row.name ? row.description : last4(row.receiverAccountNumber)}</small></span>
        </span>
        <span className="when">{when}<small>{d.toLocaleTimeString('en-IN',{hour:'numeric',minute:'2-digit'})}</small></span>
        <Status value={row.status}/>
        <b className={row.incoming ? 'positive' : ''}>{row.incoming ? '+' : '−'}{money(row.amount)}</b>
      </button>
    })}
  </section>
}

export function Spending({ rows, demo }) {
  const [span, setSpan] = useState(7)
  const [hover, setHover] = useState(null)
  const bins = span === 7 ? 7 : 6
  const width = span / bins
  const amounts = Array(bins * 2).fill(0)
  const dates = amounts.map((_, i) => day(1 - span * 2 + width * i))
  for (const t of rows) {
    if (t.incoming || t.status !== 'COMPLETED') continue
    const timestamp = new Date(t.createdAt)
    const bin = dates.findLastIndex(d => d <= timestamp)
    if (bin >= 0 && timestamp < day(1)) amounts[bin] += Number(t.amount)
  }
  const values = amounts.slice(bins)
  const sum = items => items.reduce((a,b) => a + b, 0)
  const total = sum(values)
  const prev = sum(amounts.slice(0, bins))
  const change = prev ? (total / prev - 1) * 100 : null
  const max = Math.max(...values, 1)
  const magnitude = 10 ** Math.floor(Math.log10(max))
  const ceiling = Math.ceil(max / magnitude * 2) * magnitude / 2
  const active = hover ?? values.indexOf(max)
  return <section className="panel spending">
    <div className="between">
      <h2>Spending</h2>
      <span className="select"><select aria-label="Spending period" value={span} onChange={e => { setSpan(Number(e.target.value)); setHover(null) }}>
        <option value="7">Last 7 days</option><option value="30">Last 30 days</option>
      </select><ChevronDown size={15}/></span>
    </div>
    <strong>{money(total)}</strong>
    {change !== null ? <div className="change inline">
      <span className={change > 0 ? 'up' : ''}>{change > 0 ? <TrendingUp/> : <TrendingDown/>}{Math.abs(change).toFixed(1)}%</span>
      vs previous {span} days
    </div> : <p>{demo ? 'Completed spending' : 'Completed outgoing transfers'}</p>}
    <div className="chart" onMouseLeave={() => setHover(null)}>
      {[4,3,2,1,0].map(n => {
        const val = ceiling * n / 4
        return <div className="gridline" key={n} style={{top: (4-n)*25+'%'}}>
          <span>₹{val >= 1000 ? +(val / 1000).toFixed(2) + 'k' : +val.toFixed(2)}</span>
        </div>
      })}
      {values.map((v,i) => {
        const label = date(dates[i + bins], width === 1 ? {weekday:'short'} : {day:'numeric',month:'short'})
        return <button className={'bar ' + (active === i ? 'highlight' : '')} key={i}
          aria-label={label + ', ' + width + ' day total ' + money(v)}
          onMouseEnter={() => setHover(i)} onFocus={() => setHover(i)} onBlur={() => setHover(null)}
          onClick={() => setHover(i)}>
          <span style={{height: (v / ceiling * 100) + '%'}}>{hover === i && <em>{money(v)}</em>}</span>
          <small>{label}</small>
        </button>
      })}
    </div>
  </section>
}
