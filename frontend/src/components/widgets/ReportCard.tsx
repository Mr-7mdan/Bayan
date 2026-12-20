"use client"

import { useEffect, useMemo, useRef, useState } from 'react'
import { useTranslations } from 'next-intl'
import dynamic from 'next/dynamic'
import { useQueries, useQuery, useQueryClient } from '@tanstack/react-query'
import { Api, QueryApi, asOfNow, getQueryAsOf, type SyncFreshness } from '@/lib/api'
import { useAuth } from '@/components/providers/AuthProvider'
import { useFilters } from '@/components/providers/FiltersProvider'
import type { WidgetConfig, ReportElement, ReportVariable, ReportTableCell } from '@/types/widgets'
import ErrorBoundary from '@/components/dev/ErrorBoundary'
import { PresetConfig, presetConfigToLabel, LEGACY_PRESET_MAP } from '@/lib/datePresets'
import { matchConditionalRule, ICON_GLYPH } from '@/lib/conditionalFormat'

const ChartCard = dynamic(() => import('@/components/widgets/ChartCard'), { ssr: false })

// ── Report variable query concurrency limiter ────────────────────────────────
// Caps simultaneous /spec calls per browser tab so the backend thread pool
// is not saturated by a single report with many variables.
const _REPORT_QUERY_CONCURRENCY = 6
let _reportQueryActive = 0
const _reportQueryQueue: Array<() => void> = []
function _reportQueryAcquire(signal?: AbortSignal): Promise<void> {
  // Abortable: when the As-of date or filters change, queued requests for the old
  // values are dropped instead of still hitting the server.
  return new Promise((resolve, reject) => {
    const aborted = () => reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'))
    if (signal?.aborted) return aborted()
    if (_reportQueryActive < _REPORT_QUERY_CONCURRENCY) {
      _reportQueryActive++
      resolve()
      return
    }
    const go = () => { signal?.removeEventListener('abort', onAbort); _reportQueryActive++; resolve() }
    const onAbort = () => {
      const i = _reportQueryQueue.indexOf(go)
      if (i >= 0) _reportQueryQueue.splice(i, 1)
      aborted()
    }
    signal?.addEventListener('abort', onAbort, { once: true })
    _reportQueryQueue.push(go)
  })
}
function _reportQueryRelease(): void {
  _reportQueryActive = Math.max(0, _reportQueryActive - 1)
  if (_reportQueryQueue.length > 0) {
    const next = _reportQueryQueue.shift()!
    next()
  }
}
// ─────────────────────────────────────────────────────────────────────────────

// Format date using a pattern like "dd MMM yyyy", "dd/MM/yyyy", "MMM yyyy", "HH:mm"
function formatDateStr(date: Date, pattern: string): string {
  const months = ['January','February','March','April','May','June','July','August','September','October','November','December']
  const monthsShort = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']
  const days = ['Sunday','Monday','Tuesday','Wednesday','Thursday','Friday','Saturday']
  const daysShort = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat']
  const pad = (n: number, len = 2) => String(n).padStart(len, '0')

  let result = pattern
  result = result.replace(/yyyy/g, String(date.getFullYear()))
  result = result.replace(/yy/g, String(date.getFullYear()).slice(-2))
  result = result.replace(/MMMM/g, months[date.getMonth()])
  result = result.replace(/MMM/g, monthsShort[date.getMonth()])
  result = result.replace(/MM/g, pad(date.getMonth() + 1))
  result = result.replace(/dddd/g, days[date.getDay()])
  result = result.replace(/ddd/g, daysShort[date.getDay()])
  result = result.replace(/dd/g, pad(date.getDate()))
  result = result.replace(/HH/g, pad(date.getHours()))
  result = result.replace(/mm/g, pad(date.getMinutes()))
  result = result.replace(/ss/g, pad(date.getSeconds()))
  return result
}

// Holiday dates (YYYY-MM-DD) from the admin Holidays page; set by ReportCard.
let _holidays: Set<string> = new Set()
// Last working day strictly before d: skips weekends and holidays.
function prevWorkday(d: Date): Date {
  const we = ((typeof process !== 'undefined' && process.env?.NEXT_PUBLIC_WEEKENDS) || 'SAT_SUN').toUpperCase() === 'FRI_SAT' ? [5, 6] : [0, 6]
  const c = new Date(d.getFullYear(), d.getMonth(), d.getDate())
  do c.setDate(c.getDate() - 1)
  while (we.includes(c.getDay()) || _holidays.has(formatDateStr(c, 'yyyy-MM-dd')))
  return c
}

// Resolve a datetime expression (period cell type) to a display string — no variable needed
function resolveDatetimeExprToString(expr: string | PresetConfig): string {
  // Handle structured PresetConfig objects
  if (typeof expr === 'object' && expr !== null && 'period' in expr) {
    return presetConfigToLabel(expr as PresetConfig)
  }
  // Handle JSON-stringified PresetConfig
  if (typeof expr === 'string' && expr.startsWith('{')) {
    try {
      const parsed = JSON.parse(expr)
      if (parsed && typeof parsed === 'object' && 'period' in parsed) {
        return presetConfigToLabel(parsed as PresetConfig)
      }
    } catch {}
  }
  const now = asOfNow()
  const today = new Date(now.getFullYear(), now.getMonth(), now.getDate())
  const _weekendsEnv = (typeof process !== 'undefined' && (process.env?.NEXT_PUBLIC_WEEKENDS || '')) || 'SAT_SUN'
  const weekendDaysJs = _weekendsEnv.toUpperCase() === 'FRI_SAT' ? [5, 6] : [0, 6]
  const _WSD_MAP: Record<string,number> = { SUN:0, MON:1, TUE:2, WED:3, THU:4, FRI:5, SAT:6 }
  const wsdNum = _WSD_MAP[((typeof process !== 'undefined' && (process.env?.NEXT_PUBLIC_WEEK_START_DAY||''))||'SUN').toUpperCase()] ?? 0
  const startOfWeek = (d: Date) => { const s = new Date(d.getFullYear(),d.getMonth(),d.getDate()); s.setDate(s.getDate()-((s.getDay()-wsdNum+7)%7)); return s }
  const workingWeekStartJs = _weekendsEnv.toUpperCase() === 'FRI_SAT' ? 0 : 1
  const startOfWorkingWeek = (d: Date) => { const s = new Date(d.getFullYear(),d.getMonth(),d.getDate()); while (s.getDay()!==workingWeekStartJs) s.setDate(s.getDate()-1); return s }
  const isoWeek = (d: Date) => { const dt=new Date(Date.UTC(d.getFullYear(),d.getMonth(),d.getDate())); const dn=dt.getUTCDay()||7; dt.setUTCDate(dt.getUTCDate()+4-dn); const y1=new Date(Date.UTC(dt.getUTCFullYear(),0,1)); return Math.ceil((((dt as any)-(y1 as any))/86400000+1)/7) }
  const _ms=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']
  const dmm = (d: Date) => `${String(d.getDate()).padStart(2,'0')} ${_ms[d.getMonth()]}`
  const weekRangeStr = (s: Date) => { const e=new Date(s); e.setDate(e.getDate()+6); return `W${isoWeek(s)} (${dmm(s)} - ${dmm(e)})` }
  // Working week spans Mon–Fri (SAT_SUN) or Sun–Thu (FRI_SAT) → always 4 days after start
  const workingWeekRangeStr = (s: Date) => { const e=new Date(s); e.setDate(e.getDate()+4); return `W${isoWeek(s)} (${dmm(s)} - ${dmm(e)})` }
  const weekendDaysJs2 = weekendDaysJs // alias for use inside case blocks
  switch (expr) {
    case 'today': return formatDateStr(today, 'dd MMM yy')
    case 'yesterday': { const d=new Date(today); d.setDate(d.getDate()-1); return formatDateStr(d,'dd MMM yy') }
    case 'day_before_yesterday': { const d=new Date(today); d.setDate(d.getDate()-2); return formatDateStr(d,'dd MMM yy') }
    case 'last_working_day': return formatDateStr(prevWorkday(today),'dd MMM yy')
    case 'day_before_last_working_day': return formatDateStr(prevWorkday(prevWorkday(today)),'dd MMM yy')
    case 'twwtlwd': { const ws=startOfWorkingWeek(today); const lwd=prevWorkday(today); return `${dmm(ws)} - ${dmm(lwd)}` }
    case 'last_working_week': { const ws=startOfWorkingWeek(today); if (weekendDaysJs2.includes(today.getDay())) { return workingWeekRangeStr(ws) } return `W${isoWeek(ws)} (${dmm(ws)} - ${dmm(today)})` }
    case 'week_before_last_working_week': { const ws=startOfWorkingWeek(today); const s=new Date(ws); s.setDate(s.getDate()-7); return workingWeekRangeStr(s) }
    case 'this_week': return weekRangeStr(startOfWeek(today))
    case 'last_week': { const s=startOfWeek(today); s.setDate(s.getDate()-7); return weekRangeStr(s) }
    case 'week_before_last': { const s=startOfWeek(today); s.setDate(s.getDate()-14); return weekRangeStr(s) }
    case 'eof_last_working_week': return formatDateStr(prevWorkday(today),'dd MMM yy')
    case 'eof_week_before_last_working_week': return formatDateStr(prevWorkday(startOfWorkingWeek(prevWorkday(today))),'dd MMM yy')
    case 'eof_this_week': { const next=new Date(today); next.setDate(next.getDate()+1); return formatDateStr(prevWorkday(next),'dd MMM yy') }
    case 'eof_last_week': { return formatDateStr(prevWorkday(startOfWeek(today)),'dd MMM yy') }
    case 'this_month': return `${_ms[today.getMonth()]}-${today.getFullYear()}`
    case 'last_month': { const d=new Date(today.getFullYear(),today.getMonth()-1,1); return `${_ms[d.getMonth()]}-${d.getFullYear()}` }
    case 'last_working_month': { const d=new Date(today.getFullYear(),today.getMonth()-1,1); return `${_ms[d.getMonth()]}-${d.getFullYear()}` }
    case 'month_before_last_working_month': { const d=new Date(today.getFullYear(),today.getMonth()-2,1); return `${_ms[d.getMonth()]}-${d.getFullYear()}` }
    case 'tmtlwd': { const lwd=prevWorkday(today); return `${dmm(new Date(today.getFullYear(),today.getMonth(),1))} - ${dmm(lwd)}` }
    case 'eof_this_month': return formatDateStr(prevWorkday(new Date(today.getFullYear(),today.getMonth(),today.getDate()+1)),'dd MMM yy')
    case 'eof_last_month': { return formatDateStr(prevWorkday(new Date(today.getFullYear(),today.getMonth(),1)),'dd MMM yy') }
    case 'eof_last_working_month': return formatDateStr(prevWorkday(today),'dd MMM yy')
    case 'eof_month_before_last_working_month': { const lwd=prevWorkday(today); return formatDateStr(prevWorkday(new Date(lwd.getFullYear(),lwd.getMonth(),1)),'dd MMM yy') }
    case 'this_quarter': { const q=Math.floor(today.getMonth()/3)+1; return `Q${q} ${today.getFullYear()}` }
    case 'last_quarter': { const q=Math.floor(today.getMonth()/3); const pq=q===0?4:q; const yr=q===0?today.getFullYear()-1:today.getFullYear(); return `Q${pq} ${yr}` }
    case 'this_year': return String(today.getFullYear())
    case 'last_year': return String(today.getFullYear()-1)
    case 'ytlwd': { const lwd=prevWorkday(today); return `${dmm(new Date(today.getFullYear(),0,1))} - ${dmm(lwd)}` }
    case 'ytd': return `${dmm(new Date(today.getFullYear(),0,1))} - ${dmm(today)}`
    case 'mtd': return `${dmm(new Date(today.getFullYear(),today.getMonth(),1))} - ${dmm(today)}`
    default: return expr
  }
}

// Format a resolved numeric value according to the variable's format setting
function formatValue(raw: unknown, variable: ReportVariable, formatOverride?: string): string {
  // Handle datetime variables
  if (variable.type === 'datetime') {
    const prefix = variable.prefix || ''
    const suffix = variable.suffix || ''
    if (typeof raw === 'string' || raw instanceof Date) {
      const date = raw instanceof Date ? raw : new Date(raw)
      if (!isNaN(date.getTime())) {
        const fmt = variable.dateFormat || 'dd MMM yyyy'
        return `${prefix}${formatDateStr(date, fmt)}${suffix}`
      }
      // Non-date strings (week ranges, month labels, year labels) — pass through with prefix/suffix
      return `${prefix}${String(raw)}${suffix}`
    }
    return String(raw ?? '')
  }

  const num = Number(raw)
  const prefix = variable.prefix || ''
  const suffix = variable.suffix || ''
  if (raw == null || raw === '' || isNaN(num)) return `${prefix}${String(raw ?? '—')}${suffix}`
  const fmt = (formatOverride && formatOverride !== 'none') ? formatOverride : (variable.format || 'none')
  let str: string
  switch (fmt) {
    case 'short': str = num >= 1e9 ? `${(num/1e9).toFixed(1)}B` : num >= 1e6 ? `${(num/1e6).toFixed(1)}M` : num >= 1e3 ? `${(num/1e3).toFixed(1)}K` : num.toFixed(0); break
    case 'currency': str = num.toLocaleString(undefined, { style: 'currency', currency: 'USD', maximumFractionDigits: 0 }); break
    case 'percent': str = `${(num * 100).toFixed(1)}%`; break
    case 'wholeNumber': str = Math.round(num).toLocaleString(); break
    case 'oneDecimal': str = num.toLocaleString(undefined, { minimumFractionDigits: 1, maximumFractionDigits: 1 }); break
    case 'twoDecimals': str = num.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 }); break
    default: str = String(raw)
  }
  return `${prefix}${str}${suffix}`
}

// Build query options for a single variable (used by useQueries)
// Uses the same query path as KPI/Chart widgets: y + agg (no x → no GROUP BY)
function buildVarQueryOptions(variable: ReportVariable, globalFilters: Record<string, any>) {
  return {
    queryKey: ['report-var', variable.id, variable.datasourceId, variable.source, variable.value?.field, variable.value?.agg, variable.value?.avgDateField, variable.value?.avgNumerator, variable.value?.applyHolidays, JSON.stringify(variable.where), JSON.stringify(globalFilters), variable.multiplyBy, variable.divideBy, variable.roundMode, variable.roundDecimals, getQueryAsOf()],
    queryFn: async ({ signal }) => {
      if (!variable.source || !variable.value?.field) return null
      await _reportQueryAcquire(signal)
      try {
      const agg = variable.value.agg && variable.value.agg !== 'none' ? variable.value.agg : null
      const field = variable.value.field
      const where: Record<string, any> = { ...(variable.where || {}), ...(globalFilters || {}) }
      // Strip stale explicit __gte/__lt for any field that has a __date_preset.
      // The backend resolves the preset at query time so stored dates are always stale.
      for (const key of Object.keys(where)) {
        if (key.endsWith('__date_preset')) {
          const base = key.slice(0, -'__date_preset'.length)
          delete where[`${base}__gte`]
          delete where[`${base}__lt`]
        }
      }
      // For period-average vars: map global startDate/endDate onto avgDateField as gte/lt bounds.
      // This wires the dashboard date range picker into the period-average calculation.
      const isPeriodAvg = agg === 'avg_daily' || agg === 'avg_wday' || agg === 'avg_weekly' || agg === 'avg_monthly' || agg === 'last_daily_sum' || agg === 'ma7' || agg === 'ma14' || agg === 'ma30' || agg === 'ma60'
      if (isPeriodAvg && variable.value?.avgDateField) {
        const dc = variable.value.avgDateField
        if (globalFilters?.startDate && !where[`${dc}__gte`]) where[`${dc}__gte`] = globalFilters.startDate
        if (globalFilters?.endDate   && !where[`${dc}__lt`])  where[`${dc}__lt`]  = globalFilters.endDate
      }
      // Ensure __weekends and __week_start_day are always sent when a LEGACY STRING date preset is present
      // For new structured PresetConfig objects, these are self-contained (include_weekends field)
      const datePresetKeys = Object.keys(where).filter(k => k.endsWith('__date_preset'))
      for (const dpKey of datePresetKeys) {
        const val = where[dpKey]
        if (typeof val === 'string') {
          // Legacy string preset — inject meta keys
          if (!where['__weekends']) where['__weekends'] = (typeof process !== 'undefined' && process.env?.NEXT_PUBLIC_WEEKENDS) || 'SAT_SUN'
          if (!where['__week_start_day']) where['__week_start_day'] = (typeof process !== 'undefined' && process.env?.NEXT_PUBLIC_WEEK_START_DAY) || 'SUN'
          break
        }
        // Structured PresetConfig — no meta keys needed, backend reads from object
      }
      const hasWhere = Object.keys(where).length > 0

      let rawValue: number | null = null
      
      if (agg) {
        // Same pattern as KpiCard: set y + agg, NO x (avoids GROUP BY)
        const spec: any = {
          source: variable.source,
          agg,
          y: field.trim(),
          where: hasWhere ? where : undefined,
        }
        // Period-average agg types need the date field for COUNT(DISTINCT period)
        const isPeriodAvg = agg === 'avg_daily' || agg === 'avg_wday' || agg === 'avg_weekly' || agg === 'avg_monthly' || agg === 'last_daily_sum' || agg === 'ma7' || agg === 'ma14' || agg === 'ma30' || agg === 'ma60'
        if (isPeriodAvg && variable.value?.avgDateField) {
          spec.avgDateField = variable.value.avgDateField
          if (variable.value.avgNumerator) spec.avgNumerator = variable.value.avgNumerator
          if (variable.value.applyHolidays) spec.applyHolidays = true
        }
        console.log(`[ReportCard] Querying var=${variable.name}, agg=${agg}, field=${field}, where=`, where)
        const r = await QueryApi.querySpec({ spec, datasourceId: variable.datasourceId, limit: 1000, offset: 0, includeTotal: false }, signal)
        console.log(`[ReportCard] Response for var=${variable.name}:`, { columns: r?.columns, rows: r?.rows, rowCount: r?.rows?.length })
        if (!r?.rows?.length) {
          console.log(`[ReportCard] No rows for var=${variable.name}, returning null`)
          return null
        }
        // Backend returns columns like ['value'] or [fieldName] for a simple aggregate
        const cols = (r.columns || []) as string[]
        const rows = r.rows as any[]
        // Sum all rows in case backend returns multiple (shouldn't for no-x aggregate)
        const valIdx = cols.includes('value') ? cols.indexOf('value') : (cols.length > 1 ? cols.length - 1 : 0)
        // Check if ALL values are null (backend returns null when no matching data)
        const allNull = rows.every((row: any) => {
          const cell = Array.isArray(row) ? row[valIdx] : row
          return cell === null || cell === undefined
        })
        if (allNull) { rawValue = null } else {
          let total = 0
          for (const row of rows) {
            const v = Array.isArray(row) ? Number(row[valIdx] ?? 0) : Number(row ?? 0)
            if (!isNaN(v)) total += v
          }
          rawValue = total
        }
      } else {
        // No aggregation: fetch raw first row value
        const spec: any = {
          source: variable.source,
          select: [field.trim()],
          where: hasWhere ? where : undefined,
          limit: 1,
          offset: 0,
        }
        const r = await QueryApi.querySpec({ spec, datasourceId: variable.datasourceId, limit: 1, offset: 0, includeTotal: false }, signal)
        if (!r?.rows?.length) return null
        rawValue = Number(r.rows[0]?.[0] ?? 0)
      }

      // Apply calculations
      if (rawValue != null && !isNaN(rawValue)) {
        // 1. Multiply
        if (variable.multiplyBy != null && !isNaN(variable.multiplyBy)) {
          rawValue = rawValue * variable.multiplyBy
        }
        // 2. Divide
        if (variable.divideBy != null && !isNaN(variable.divideBy) && variable.divideBy !== 0) {
          rawValue = rawValue / variable.divideBy
        }
        // 3. Round
        if (variable.roundMode && variable.roundMode !== 'none') {
          const decimals = variable.roundDecimals ?? 0
          const multiplier = Math.pow(10, decimals)
          switch (variable.roundMode) {
            case 'round':
              rawValue = Math.round(rawValue * multiplier) / multiplier
              break
            case 'roundup':
              rawValue = Math.ceil(rawValue * multiplier) / multiplier
              break
            case 'rounddown':
              rawValue = Math.floor(rawValue * multiplier) / multiplier
              break
          }
        }
      }

      return rawValue
      } catch (err) {
        console.error(`[ReportCard] queryFn ERROR for var=${variable.name}:`, err)
        throw err
      } finally {
        _reportQueryRelease()
      }
    },
    enabled: !!(variable.source && variable.value?.field),
    staleTime: 30_000,
    placeholderData: undefined,
    retry: 2,
    refetchOnMount: true,
    refetchOnWindowFocus: false,
  }
}

// Render a single report element
function ReportElementView({ element, variables, resolvedValues, allWidgets }: {
  element: ReportElement
  variables: ReportVariable[]
  resolvedValues: Record<string, { value: unknown; loading: boolean }>
  allWidgets?: Record<string, WidgetConfig>
}) {
  const t = useTranslations('reports')
  const resolveText = (text: string | undefined | null): string => {
    if (!text) return text ?? ''
    return text.replace(/\{\{\s*([^}]+?)\s*\}\}/g, (_, name) => {
      const trimmed = name.trim()
      const v = variables.find(v => v.name === trimmed)
      if (!v) return `{{${trimmed}}}`
      const rv = resolvedValues[v.id]
      if (!rv) return `{{${trimmed}}}`
      if (rv.loading) return '…'
      return formatValue(rv.value, v)
    })
  }

  if (element.type === 'label') {
    const lbl = element.label
    if (!lbl) return null
    return (
      <div
        className="h-full w-full overflow-hidden"
        style={{
          backgroundColor: lbl.backgroundColor || undefined,
          textAlign: lbl.align || 'left',
          display: 'flex',
          alignItems: lbl.verticalAlign === 'bottom' ? 'flex-end' : lbl.verticalAlign === 'middle' ? 'center' : 'flex-start',
          border: lbl.borderStyle && lbl.borderStyle !== 'none' ? `1px ${lbl.borderStyle} ${lbl.borderColor || 'hsl(var(--border))'}` : undefined,
          padding: lbl.padding != null ? `${lbl.padding}px` : '4px',
        }}
      >
        <span 
          className="w-full"
          style={{
            fontSize: lbl.fontSize ? `${lbl.fontSize}px` : undefined,
            fontWeight: lbl.fontWeight === 'bold' ? 700 : lbl.fontWeight === 'semibold' ? 600 : 400,
            fontStyle: lbl.fontStyle === 'italic' ? 'italic' : undefined,
            color: lbl.color || undefined,
          }}
        >{resolveText(lbl.text || '')}</span>
      </div>
    )
  }

  if (element.type === 'image') {
    const img = element.image
    if (!img?.url) return <div className="h-full w-full flex items-center justify-center text-muted-foreground text-xs">No image URL</div>
    return (
      <div className="h-full w-full overflow-hidden">
        <img
          src={img.url}
          alt={img.alt || ''}
          className="w-full h-full"
          style={{
            objectFit: img.objectFit || 'contain',
          }}
        />
      </div>
    )
  }

  if (element.type === 'spaceholder') {
    const v = variables.find(v => v.id === element.variableId)
    if (!v) return <div className="h-full w-full flex items-center justify-center text-muted-foreground text-xs">{t('widgetStates.noVariable')}</div>
    const rv = resolvedValues[v.id]
    if (!rv || rv.loading) return <div className="h-full w-full flex items-center justify-center text-muted-foreground text-xs animate-pulse">{t('widgetStates.loadingEllipsis')}</div>
    let condRule: ReturnType<typeof matchConditionalRule> = null
    if (v.conditionalFormat?.enabled) {
      const num = Number(rv.value)
      if (Number.isFinite(num)) condRule = matchConditionalRule(num, v.conditionalFormat)
    }
    const txt = formatValue(rv.value, v)
    const iconPos = (v.conditionalFormat?.iconPosition || 'left') as 'left' | 'right'
    const hasIcon = !!(condRule?.icon && condRule.icon !== 'none')
    const iconSlot = hasIcon ? (
      <span style={{ color: condRule!.iconColor, display: 'inline-block', minWidth: '1em', textAlign: 'center' }}>
        {ICON_GLYPH[condRule!.icon!]}
      </span>
    ) : null
    return (
      <div
        className="h-full w-full flex items-center justify-center text-lg font-semibold gap-1"
        style={{
          color: condRule?.textColor || undefined,
          backgroundColor: condRule?.bgColor || undefined,
        }}
      >
        {iconPos === 'left' && iconSlot}
        <span>{txt}</span>
        {iconPos === 'right' && iconSlot}
      </div>
    )
  }

  if (element.type === 'table') {
    const tbl = element.table
    if (!tbl) return null

    // Compute which headers should merge with subheaders (rowSpan=2)
    // A header merges if mergeBlankSubheaders is on and ALL subheader cells under it are blank
    const mergeMap: boolean[] = [] // per-header: true = rowSpan=2 (merged)
    if (tbl.subheaders && tbl.mergeBlankSubheaders) {
      let subIdx = 0
      for (const h of tbl.headers) {
        const header = typeof h === 'string' ? { text: h, colspan: 1 } : h
        const span = header.colspan || 1
        let allBlank = true
        for (let k = 0; k < span; k++) {
          if (tbl.subheaders[subIdx + k] && tbl.subheaders[subIdx + k].trim() !== '') {
            allBlank = false
            break
          }
        }
        mergeMap.push(allBlank)
        subIdx += span
      }
    }
    const hasSubRow = tbl.subheaders && tbl.subheaders.length > 0 && (!tbl.mergeBlankSubheaders || mergeMap.some(m => !m))
    // Build subheader cells to render (skip cells under merged headers)
    const subCells: { text: string; colIdx: number }[] = []
    if (hasSubRow && tbl.subheaders) {
      let subIdx = 0
      for (let hi = 0; hi < tbl.headers.length; hi++) {
        const rawH = tbl.headers[hi]
        const header = typeof rawH === 'string' ? { text: rawH, colspan: 1 } : rawH
        const span = header.colspan || 1
        if (!mergeMap[hi]) {
          for (let k = 0; k < span; k++) {
            subCells.push({ text: tbl.subheaders[subIdx + k] || '', colIdx: subIdx + k })
          }
        }
        subIdx += span
      }
    }

    const bStyle = tbl.borderStyle || 'solid'
    const bWidth = bStyle === 'none' ? 0 : '1px'
    const bColor = tbl.borderColor || 'hsl(var(--border))'

    return (
      <div className="h-full w-full overflow-auto">
        <table
          className="w-full border-collapse"
          style={{
            borderStyle: bStyle,
            borderWidth: bWidth,
            borderColor: bColor,
            borderRadius: tbl.borderRadius ? `${tbl.borderRadius}px` : undefined,
            overflow: tbl.borderRadius ? 'hidden' : undefined,
            // table-layout: fixed lets the browser honor explicit <col> widths
            // (otherwise content sizes them). Only switch to fixed when any
            // column has an explicit pixel width — auto-fit rows otherwise.
            tableLayout: (tbl.colWidths || []).some(w => w && w > 0) ? 'fixed' : 'auto',
          }}
        >
          {tbl.colWidths && tbl.colWidths.some(w => w > 0) && (
            <colgroup>
              {tbl.colWidths.map((w, i) => (
                <col key={i} style={{ width: w > 0 ? `${w}px` : undefined }} />
              ))}
            </colgroup>
          )}
          {tbl.headers.length > 0 && (
            <thead>
              <tr style={{ height: tbl.headerHeight ? `${tbl.headerHeight}px` : undefined }}>
                {tbl.headers.map((h, i) => {
                  const header = typeof h === 'string' ? { text: h } : h
                  const merged = mergeMap[i]
                  return (
                    <th
                      key={i}
                      colSpan={header.colspan || 1}
                      rowSpan={merged && hasSubRow ? 2 : undefined}
                      className="px-2 py-1"
                      style={{
                        backgroundColor: tbl.headerBg || 'hsl(var(--secondary))',
                        color: tbl.headerColor || 'hsl(var(--foreground))',
                        fontSize: tbl.headerFontSize ? `${tbl.headerFontSize}px` : '12px',
                        fontWeight: tbl.headerFontWeight === 'semibold' ? 600 : tbl.headerFontWeight === 'bold' || !tbl.headerFontWeight ? 700 : 400,
                        textAlign: tbl.headerAlign || 'left',
                        borderStyle: bStyle,
                        borderWidth: bWidth,
                        borderColor: bColor,
                        verticalAlign: 'middle',
                        whiteSpace: 'nowrap',
                      }}
                    >
                      {resolveText(header.text)}
                    </th>
                  )
                })}
              </tr>
              {hasSubRow && (
                <tr>
                  {subCells.map((sc) => (
                    <th
                      key={sc.colIdx}
                      className="px-2 py-1"
                      style={{
                        backgroundColor: tbl.subheaderBg || tbl.headerBg || 'hsl(var(--secondary))',
                        color: tbl.subheaderColor || tbl.headerColor || 'hsl(var(--foreground))',
                        fontSize: tbl.subheaderFontSize ? `${tbl.subheaderFontSize}px` : '11px',
                        fontWeight: tbl.subheaderFontWeight === 'bold' ? 700 : tbl.subheaderFontWeight === 'semibold' ? 600 : 400,
                        textAlign: tbl.subheaderAlign || tbl.headerAlign || 'left',
                        borderStyle: bStyle,
                        borderWidth: bWidth,
                        borderColor: bColor,
                        whiteSpace: 'nowrap',
                        width: tbl.colWidths?.[sc.colIdx] ? `${tbl.colWidths[sc.colIdx]}px` : undefined,
                      }}
                    >
                      {resolveText(sc.text)}
                    </th>
                  ))}
                </tr>
              )}
            </thead>
          )}
          <tbody>
            {(tbl.cells || []).map((row, ri) => {
              const rs = tbl.rowStyles?.[ri]
              const rowBg = rs?.bg || (tbl.stripedRows && ri % 2 === 1 ? 'hsl(var(--secondary)/0.4)' : undefined)
              return (
                <tr
                  key={ri}
                  style={{
                    backgroundColor: rowBg,
                    // Explicit row height only takes effect when wrap is enabled.
                    // Without wrap, every cell is single-line; forcing a height
                    // would just create empty vertical space.
                    height: (tbl.wrapText && tbl.rowHeights?.[ri]) ? `${tbl.rowHeights[ri]}px` : undefined,
                  }}
                >
                  {row.map((cell, ci) => {
                    if (cell._merged) return null
                    // Resolve conditional formatting for variable cells (applies to cell bg/color + icon)
                    let condRule: ReturnType<typeof matchConditionalRule> = null
                    if (cell.type === 'spaceholder') {
                      const vCell = variables.find(vv => vv.id === cell.variableId)
                      const rvCell = vCell ? resolvedValues[vCell.id] : undefined
                      if (vCell?.conditionalFormat?.enabled && rvCell && !rvCell.loading) {
                        const num = Number(rvCell.value)
                        if (Number.isFinite(num)) condRule = matchConditionalRule(num, vCell.conditionalFormat)
                      }
                    }
                    // Determine icon position from the variable's conditionalFormat (defaults to 'left')
                    const vCellForIcon = cell.type === 'spaceholder' ? variables.find(vv => vv.id === cell.variableId) : undefined
                    const iconPos = (vCellForIcon?.conditionalFormat?.iconPosition || 'left') as 'left' | 'right'
                    const hasIcon = !!(condRule?.icon && condRule.icon !== 'none')
                    const cellAlign = cell.style?.align || 'left'
                    const cspan = cell.colspan || 1
                    const rspan = cell.rowspan || 1
                    return (
                    <td
                      key={ci}
                      colSpan={cspan}
                      rowSpan={rspan}
                      className="px-2 py-1"
                      style={{
                        fontSize: rs?.fontSize ? `${rs.fontSize}px` : cell.style?.fontSize ? `${cell.style.fontSize}px` : '12px',
                        fontWeight: rs?.fontWeight === 'bold' ? 700 : rs?.fontWeight === 'semibold' ? 600 : cell.style?.fontWeight === 'bold' ? 700 : cell.style?.fontWeight === 'semibold' ? 600 : 400,
                        fontStyle: cell.style?.fontStyle === 'italic' ? 'italic' : undefined,
                        color: condRule?.textColor || rs?.color || cell.style?.color || undefined,
                        backgroundColor: condRule?.bgColor || cell.style?.backgroundColor || undefined,
                        textAlign: cellAlign,
                        verticalAlign: cell.style?.verticalAlign || 'middle',
                        borderStyle: bStyle,
                        borderWidth: bWidth,
                        borderColor: bColor,
                        ...(rs?.borderTopStyle ? { borderTopStyle: rs.borderTopStyle } : {}),
                        ...(rs?.borderTopColor ? { borderTopColor: rs.borderTopColor } : {}),
                        ...(rs?.borderTopWidth != null ? { borderTopWidth: `${rs.borderTopWidth}px` } : {}),
                        ...(rs?.borderBottomStyle ? { borderBottomStyle: rs.borderBottomStyle } : {}),
                        ...(rs?.borderBottomColor ? { borderBottomColor: rs.borderBottomColor } : {}),
                        ...(rs?.borderBottomWidth != null ? { borderBottomWidth: `${rs.borderBottomWidth}px` } : {}),
                        // Wrap toggle from the table-level setting. Without wrap,
                        // text stays on a single line (default analytics-table look);
                        // with wrap, text breaks at word boundaries so multi-line
                        // content fits inside fixed-width columns.
                        whiteSpace: tbl.wrapText ? 'normal' : 'nowrap',
                        wordBreak: tbl.wrapText ? 'break-word' as const : undefined,
                        overflow: tbl.wrapText ? undefined : 'hidden',
                        textOverflow: tbl.wrapText ? undefined : 'ellipsis',
                      }}
                    >
                      {cell.type === 'period'
                        ? resolveDatetimeExprToString(cell.datetimeExpr || '')
                        : cell.type === 'spaceholder'
                        ? (() => {
                            const v = variables.find(v => v.id === cell.variableId)
                            if (!v) return <span className="text-muted-foreground">—</span>
                            const rv = resolvedValues[v.id]
                            if (!rv || rv.loading) return <span className="text-muted-foreground animate-pulse">…</span>
                            const txt = formatValue(rv.value, v, cell.style?.numberFormat)
                            // Icon in fixed-width slot so icons align vertically across rows,
                            // independent of the value text. When no icon present we still
                            // render an empty slot to keep text positions consistent within the column.
                            const iconSlot = (
                              <span
                                aria-hidden
                                style={{
                                  display: 'inline-block',
                                  width: '1em',
                                  minWidth: '1em',
                                  textAlign: 'center',
                                  color: hasIcon ? condRule!.iconColor : undefined,
                                  flexShrink: 0,
                                }}
                              >
                                {hasIcon ? ICON_GLYPH[condRule!.icon!] : ''}
                              </span>
                            )
                            return (
                              <span
                                style={{
                                  display: 'inline-flex',
                                  alignItems: 'center',
                                  gap: '0.35em',
                                  width: '100%',
                                  justifyContent:
                                    cellAlign === 'center' ? 'center' :
                                    cellAlign === 'right'  ? 'flex-end' :
                                    'flex-start',
                                }}
                              >
                                {iconPos === 'left' ? (
                                  <>
                                    {iconSlot}
                                    <span>{txt}</span>
                                  </>
                                ) : (
                                  <>
                                    <span>{txt}</span>
                                    {iconSlot}
                                  </>
                                )}
                              </span>
                            )
                          })()
                        : resolveText(cell.text || '')
                      }
                    </td>
                    )
                  })}
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    )
  }

  if (element.type === 'chart') {
    const linked = element.chart
    if (!linked?.widgetId) {
      return (
        <div className="h-full w-full flex flex-col items-center justify-center gap-1 text-muted-foreground text-xs">
          <span>Chart not linked</span>
          <span className="text-[10px] opacity-60">Open Report Builder to select a widget</span>
        </div>
      )
    }
    const w = allWidgets?.[linked.widgetId]
    if (!w) {
      return (
        <div className="h-full w-full flex flex-col items-center justify-center gap-1 text-muted-foreground text-xs">
          <span className="font-medium">{linked.title || linked.widgetId}</span>
          <span className="text-[10px] opacity-60">Widget not found on this dashboard</span>
        </div>
      )
    }
    const embeddedWidgetId = `${linked.widgetId}__rpt__${element.id}`
    // Compute a simple hash of query-affecting fields so ChartCard remounts
    // and re-fetches whenever the source widget config changes.
    const cfgHash = (() => {
      try {
        const s = JSON.stringify([w.sql, w.queryMode, w.datasourceId, w.querySpec, w.pivot, w.customColumns, w.chartType, w.options])
        let h = 0
        for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0
        return h.toString(36)
      } catch { return '0' }
    })()
    return (
      <ChartCard
        key={`${embeddedWidgetId}-${cfgHash}`}
        title={w.title}
        sql={w.sql || ''}
        datasourceId={w.datasourceId}
        type={w.chartType as any}
        options={w.options}
        queryMode={w.queryMode}
        querySpec={w.querySpec as any}
        customColumns={w.customColumns}
        pivot={w.pivot as any}
        widgetId={embeddedWidgetId}
        layout="flex"
      />
    )
  }

  return null
}

// Main ReportCard component
// Snapshot (DuckDB) tables are only as fresh as their last sync. A report's figures
// for trading day D are final only if the table synced after D closed (midnight
// after D). Returns the tables that fail that test, with a human reason.
function staleSources(fresh: SyncFreshness[] | undefined): { source: string; reason: string }[] {
  if (!fresh) return []
  const td = prevWorkday(asOfNow())
  const closedAt = new Date(td.getFullYear(), td.getMonth(), td.getDate() + 1)
  const tdLabel = td.toLocaleDateString(undefined, { day: '2-digit', month: 'short', year: 'numeric' })
  return fresh.flatMap(f => {
    if (!f.lastSuccessAt) return [{ source: f.source, reason: f.hasSyncTask ? 'has never synced successfully' : 'has no sync task' }]
    const at = new Date(f.lastSuccessAt)
    return at < closedAt ? [{ source: f.source, reason: `last synced ${at.toLocaleString()}, before trading day ${tdLabel} closed` }] : []
  })
}

export default function ReportCard({
  title,
  options,
  widgetId,
  datasourceId,
  snap,
  allWidgets,
}: {
  title: string
  options?: WidgetConfig['options']
  widgetId?: string
  datasourceId?: string
  snap?: boolean
  allWidgets?: Record<string, WidgetConfig>
}) {
  const { user } = useAuth()
  const { filters } = useFilters()
  const report = options?.report

  const elements = report?.elements || []
  const variables = report?.variables || []

  // Suspend queries while the report builder modal is open
  const [builderActive, setBuilderActive] = useState(false)
  useEffect(() => {
    const onOpen  = () => setBuilderActive(true)
    const onClose = () => setBuilderActive(false)
    window.addEventListener('report-builder-open',  onOpen)
    window.addEventListener('report-builder-close', onClose)
    return () => {
      window.removeEventListener('report-builder-open',  onOpen)
      window.removeEventListener('report-builder-close', onClose)
    }
  }, [])

  // Resolve query-based variables using useQueries (stable hook count)
  const queryVars = useMemo(() => variables.filter(v => v.type !== 'expression' && v.type !== 'datetime'), [variables])
  const queryResults = useQueries({
    queries: queryVars.map(v => ({
      ...buildVarQueryOptions(v, filters || {}),
      enabled: !builderActive && !!(v.source && v.value?.field),
    })),
  })

  // Freshness of the local snapshot tables this report reads (live DBs are skipped server-side).
  const syncItems = useMemo(() => {
    const m = new Map<string, { datasourceId: string; source: string }>()
    for (const v of queryVars) if (v.datasourceId && v.source) m.set(`${v.datasourceId}|${v.source}`, { datasourceId: v.datasourceId, source: v.source })
    return Array.from(m.values())
  }, [queryVars])
  const syncKey = JSON.stringify(syncItems)
  const syncKeyRef = useRef(syncKey)
  syncKeyRef.current = syncKey
  const freshnessQ = useQuery({
    queryKey: ['report-sync-freshness', syncKey],
    queryFn: () => QueryApi.syncFreshness(syncItems),
    enabled: !builderActive && syncItems.length > 0,
    staleTime: 0,
    refetchInterval: 5 * 60_000,
  })
  const holidaysQ = useQuery({ queryKey: ['holiday-dates'], queryFn: () => Api.holidayDates(), enabled: !builderActive, staleTime: 5 * 60_000 })
  _holidays = useMemo(() => new Set(holidaysQ.data), [holidaysQ.data])
  const stale = staleSources(freshnessQ.data)
  const queryClient = useQueryClient()
  const [pdfError, setPdfError] = useState<string | null>(null)

  // In snapshot mode, fire widget-data-ready only after all queries have resolved
  const allQueriesDone = !holidaysQ.isLoading && queryResults.every(q => !q.isLoading && !q.isFetching)
  useEffect(() => {
    if (!snap || !allQueriesDone) return
    const t = setTimeout(() => {
      try { window.dispatchEvent(new CustomEvent('widget-data-ready')) } catch {}
    }, 400)
    return () => clearTimeout(t)
  }, [snap, allQueriesDone])

  // Build resolved values map
  const resolvedValues = useMemo(() => {
    const rv: Record<string, { value: unknown; loading: boolean; failed?: boolean }> = {}

    // Query-based variables
    queryVars.forEach((v, i) => {
      const q = queryResults[i]
      // Debug: log query state including errors
      if (q?.isError) {
        console.error(`[ReportCard] Query ERROR for var=${v.name}:`, q.error)
      }
      // A failed query shows a dash, never its last cached number
      const raw = q?.isError ? null : (q?.data ?? null)
      const val = (v.reverseSign && typeof raw === 'number') ? -raw : raw
      rv[v.id] = { value: val, loading: q?.isLoading ?? false, failed: q?.isError ?? false }
      // Debug: log resolved value
      if (!q?.isLoading) {
        console.log(`[ReportCard] Resolved var=${v.name}: raw=${raw}, val=${val}, isError=${q?.isError}, status=${q?.status}`)
      }
    })

    // Datetime variables (client-side)
    for (const v of variables) {
      if (v.type !== 'datetime') continue
      const now = asOfNow()
      const today = new Date(now.getFullYear(), now.getMonth(), now.getDate())
      const expr = v.datetimeExpr || 'now'

      // Weekends config from env (SAT_SUN or FRI_SAT)
      const _weekendsEnv = (typeof process !== 'undefined' && (process.env?.NEXT_PUBLIC_WEEKENDS || '')) || 'SAT_SUN'
      const weekendDaysJs = _weekendsEnv.toUpperCase() === 'FRI_SAT' ? [5, 6] : [0, 6]

      // Week start config from env
      const _WSD_MAP: Record<string, number> = { SUN: 0, MON: 1, TUE: 2, WED: 3, THU: 4, FRI: 5, SAT: 6 }
      const _wsdEnv = ((typeof process !== 'undefined' && (process.env?.NEXT_PUBLIC_WEEK_START_DAY || '')) || 'SUN').toUpperCase()
      const wsdNum = _WSD_MAP[_wsdEnv] ?? 0
      const startOfWeek = (d: Date) => {
        const s = new Date(d.getFullYear(), d.getMonth(), d.getDate())
        const offset = (s.getDay() - wsdNum + 7) % 7
        s.setDate(s.getDate() - offset); return s
      }
      const workingWeekStartJs = _weekendsEnv.toUpperCase() === 'FRI_SAT' ? 0 : 1
      const startOfWorkingWeek = (d: Date) => {
        const s = new Date(d.getFullYear(), d.getMonth(), d.getDate())
        while (s.getDay() !== workingWeekStartJs) s.setDate(s.getDate() - 1); return s
      }

      // ISO week number
      const isoWeek = (d: Date) => {
        const dt = new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate()))
        const dn = dt.getUTCDay() || 7
        dt.setUTCDate(dt.getUTCDate() + 4 - dn)
        const y1 = new Date(Date.UTC(dt.getUTCFullYear(), 0, 1))
        return Math.ceil((((dt as any) - (y1 as any)) / 86400000 + 1) / 7)
      }
      const _ms = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']
      const dmm = (d: Date) => `${String(d.getDate()).padStart(2,'0')} ${_ms[d.getMonth()]}`
      const weekRangeStr = (start: Date) => { const end = new Date(start); end.setDate(end.getDate()+6); return `W${isoWeek(start)} (${dmm(start)} - ${dmm(end)})` }
      const workingWeekRangeStr = (start: Date) => { const end = new Date(start); end.setDate(end.getDate()+4); return `W${isoWeek(start)} (${dmm(start)} - ${dmm(end)})` }

      let val: string
      switch (expr) {
        case 'today': val = today.toISOString(); break
        case 'yesterday': { const d = new Date(today); d.setDate(d.getDate()-1); val = d.toISOString(); break }
        case 'last_working_day': val = prevWorkday(today).toISOString(); break
        case 'day_before_last_working_day': val = prevWorkday(prevWorkday(today)).toISOString(); break
        case 'this_week': val = weekRangeStr(startOfWeek(today)); break
        case 'last_week': { const s = startOfWeek(today); s.setDate(s.getDate()-7); val = weekRangeStr(s); break }
        case 'twwtlwd': { const ws = startOfWorkingWeek(today); const lwd = prevWorkday(today); val = `${dmm(ws)} - ${dmm(lwd)}`; break }
        case 'last_working_week': { const ws = startOfWorkingWeek(today); if (weekendDaysJs.includes(today.getDay())) { val = workingWeekRangeStr(ws) } else { val = `W${isoWeek(ws)} (${dmm(ws)} - ${dmm(today)})` } break }
        case 'week_before_last_working_week': { const ws = startOfWorkingWeek(today); const s = new Date(ws); s.setDate(s.getDate()-7); val = workingWeekRangeStr(s); break }
        case 'this_month': val = `${_ms[today.getMonth()]}-${today.getFullYear()}`; break
        case 'last_month': { const d = new Date(today.getFullYear(), today.getMonth()-1, 1); val = `${_ms[d.getMonth()]}-${d.getFullYear()}`; break }
        case 'this_year': val = String(today.getFullYear()); break
        case 'last_year': val = String(today.getFullYear()-1); break
        case 'ytd': { const s = new Date(today.getFullYear(),0,1); val = `${dmm(s)} - ${dmm(today)}`; break }
        case 'mtd': { const s = new Date(today.getFullYear(),today.getMonth(),1); val = `${dmm(s)} - ${dmm(today)}`; break }
        default: val = now.toISOString(); break
      }
      rv[v.id] = { value: val, loading: false }
    }

    // Expression-based variables — multi-pass so that expressions referencing
    // other expression variables (e.g. NetRevenue = GrossRevenue - Cost) resolve
    // correctly regardless of declaration order.
    // Build a regex that matches the exact variable name with proper boundaries.
    // \b doesn't work when the name contains '-' (non-word char), so we use
    // lookahead/lookbehind for non-alphanumeric-underscore characters instead.
    const varRegex = (name: string) => {
      const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
      return new RegExp(`(?<![A-Za-z0-9_])${escaped}(?![A-Za-z0-9_])`, 'g')
    }
    // Sort by name length descending so longer names (e.g. 'NetDepositsYTD-DA')
    // are substituted before shorter sub-parts (e.g. 'DA') that share a suffix.
    const sortedVars = (variables as ReportVariable[]).slice().sort((a, b) => b.name.length - a.name.length)
    const exprVars = sortedVars.filter(v => v.type === 'expression' && !!v.expression)
    // Track which expression vars are still pending resolution
    const pendingExpr = new Set(exprVars.map(v => v.id))
    let progress = true
    while (progress && pendingExpr.size > 0) {
      progress = false
      for (const v of exprVars) {
        if (!pendingExpr.has(v.id)) continue
        try {
          let expr = v.expression!
          let anyLoading = false
          let anyFailed = false
          for (const refVar of sortedVars) {
            if (refVar.id === v.id) continue
            if (!varRegex(refVar.name).test(v.expression!)) continue
            const ref = rv[refVar.id]
            if (!ref || ref.loading) { anyLoading = true; break }
            // A partial sum must not be shown as a total
            if (ref.failed) { anyFailed = true; break }
            const val = typeof ref.value === 'number' ? ref.value : parseFloat(String(ref.value || 0))
            expr = expr.replace(varRegex(refVar.name), String(val))
          }
          if (anyFailed) {
            rv[v.id] = { value: null, loading: false, failed: true }
            pendingExpr.delete(v.id)
            progress = true
            continue
          }
          // Check if any variable names remain unsubstituted
          const unresolvedRef = sortedVars.some(
            (refVar) => refVar.id !== v.id && varRegex(refVar.name).test(expr)
          )
          if (!anyLoading && !unresolvedRef) {
            const result = Function('"use strict"; return (' + expr + ')')() as number
            rv[v.id] = { value: v.reverseSign && typeof result === 'number' ? -result : result, loading: false }
            pendingExpr.delete(v.id)
            progress = true
          }
          // If still waiting (anyLoading or unresolvedRef), leave in pendingExpr for next pass
        } catch (err) {
          console.error(`Expression evaluation error for ${v.name}:`, err)
          rv[v.id] = { value: null, loading: false }
          pendingExpr.delete(v.id)
          progress = true
        }
      }
    }
    // Any expression vars still pending after no more progress = mark as loading
    for (const id of pendingExpr) {
      rv[id] = { value: null, loading: true }
    }

    return rv
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [queryVars, queryResults, variables, holidaysQ.data])

  const gridRef = useRef<HTMLDivElement | null>(null)

  useEffect(() => {
    if (!widgetId) return
    async function onDownload(e: Event) {
      const { widgetId: wid, landscape } = (e as CustomEvent).detail || {}
      if (wid !== widgetId) return
      const el = gridRef.current
      if (!el) return
      setPdfError(null)

      // Never export cached figures: refetch every value and the sync freshness,
      // and refuse to export if any of them fails.
      let fresh: SyncFreshness[] | undefined
      try {
        await queryClient.refetchQueries({ queryKey: ['report-var'], type: 'active' }, { throwOnError: true })
        await queryClient.refetchQueries({ queryKey: ['holiday-dates'], type: 'active' }, { throwOnError: true })
        await queryClient.refetchQueries({ queryKey: ['report-sync-freshness'], type: 'active' }, { throwOnError: true })
        fresh = queryClient.getQueryData<SyncFreshness[]>(['report-sync-freshness', syncKeyRef.current])
      } catch (err) {
        console.error('[ReportCard] PDF refresh failed', err)
        const failed = queryClient.getQueryCache().findAll({ queryKey: ['report-var'], type: 'active' }).filter(q => q.state.status === 'error')
        const why = String((failed[0]?.state.error as Error | undefined)?.message || (err as Error)?.message || 'unknown error').replace(/^HTTP \d+:\s*/, '').slice(0, 160)
        setPdfError(`PDF not created: ${failed.length || 'some'} figure(s) could not be recalculated (${why}). Nothing was exported.`)
        return
      }
      // Let React paint the refreshed values before capturing.
      await new Promise<void>(r => requestAnimationFrame(() => requestAnimationFrame(() => r())))

      // Snapshot the widget as shown (live values, As-of) and build the PDF in the
      // browser: no print dialog, no paper-size guessing, nothing clipped.
      const [{ toCanvas }, { jsPDF }] = await Promise.all([import('html-to-image'), import('jspdf')])
      // scroll* includes elements that overflow the configured grid
      const contentW = Math.max(el.offsetWidth, el.scrollWidth)
      const contentH = Math.max(el.offsetHeight, el.scrollHeight)
      // Snapshot text renders slightly wider than on screen, so tight nowrap cells
      // clipped their numbers to "30…". Let cells overflow while capturing.
      const capStyle = document.createElement('style')
      capStyle.textContent = '[data-pdf-capture] td{overflow:visible!important;text-overflow:clip!important}'
      document.head.appendChild(capStyle)
      el.setAttribute('data-pdf-capture', '')
      let canvas: HTMLCanvasElement
      try {
        const opts = { width: contentW, height: contentH, pixelRatio: 2, backgroundColor: '#ffffff' }
        // First pass warms the image/font decode; images (the logo) can be blank on
        // the first render, notably in Safari — known html-to-image quirk.
        await toCanvas(el, { ...opts, pixelRatio: 1 })
        canvas = await toCanvas(el, opts)
      } catch (err) {
        console.error('[ReportCard] PDF snapshot failed', err)
        return
      } finally {
        el.removeAttribute('data-pdf-capture')
        capStyle.remove()
      }

      // A4 width for the chosen orientation; page height grows to fit the report.
      const pageW = landscape ? 297 : 210
      const margin = 10
      const imgW = pageW - margin * 2
      const imgH = imgW * (contentH / contentW)
      const staleNow = staleSources(fresh)
      const top = margin + (staleNow.length ? 6 * staleNow.length + 2 : 0)
      const footer = 8
      const pageH = Math.max(landscape ? 210 : 297, top + imgH + footer + margin)
      const pdf = new jsPDF({ unit: 'mm', format: [pageW, pageH], orientation: pageW > pageH ? 'landscape' : 'portrait', compress: true })
      pdf.setFontSize(9)
      if (staleNow.length) {
        pdf.setTextColor(185, 28, 28)
        staleNow.forEach((s, i) => pdf.text(`WARNING — figures may be stale: ${s.source} ${s.reason}.`.replace(/[\u202f\u00a0]/g, ' '), margin, margin + 4 + i * 6))
      }
      pdf.addImage(canvas.toDataURL('image/png'), 'PNG', margin, top, imgW, imgH)
      pdf.setTextColor(100, 100, 100)
      pdf.setFontSize(7.5)
      const asOf = getQueryAsOf()
      const synced = (fresh || []).map(f => `${f.source} synced ${f.lastSuccessAt ? new Date(f.lastSuccessAt).toLocaleString() : 'never'}`).join(' · ')
      const t = (x: string) => x.replace(/[\u202f\u00a0]/g, ' ')
      pdf.text(t(`Generated ${new Date().toLocaleString()} · ${asOf ? `As of ${asOf}` : 'Live'}${synced ? ` · ${synced}` : ''}`), margin, top + imgH + 5)
      const d = asOfNow()
      const stamp = `${d.getFullYear()}${String(d.getMonth() + 1).padStart(2, '0')}${String(d.getDate()).padStart(2, '0')}`
      pdf.save(`${(title || 'report').replace(/[^\w.-]+/g, '_')}_${stamp}.pdf`)
    }
    window.addEventListener('widget-download-pdf', onDownload)
    return () => window.removeEventListener('widget-download-pdf', onDownload)
  }, [widgetId, title, queryClient])

  if (!report) return <div className="h-full w-full flex items-center justify-center text-muted-foreground text-sm">No report configured. Click the gear icon to open the report builder.</div>

  const gridCols = report.gridCols || 12
  const gridRows = report.gridRows || 20
  const cellSize = report.cellSize || 30

  return (
    <div className="h-full w-full overflow-auto">
      {(stale.length > 0 || freshnessQ.isError || pdfError) && (
        <div role="alert" className="m-2 rounded-md border border-red-300 bg-red-50 px-3 py-2 text-xs text-red-800 dark:border-red-800 dark:bg-red-950 dark:text-red-200">
          {stale.map(s => <div key={s.source}><b>Figures may be stale:</b> {s.source} {s.reason}. Values from this table are not final.</div>)}
          {freshnessQ.isError && <div><b>Could not verify data freshness.</b> Treat snapshot figures as unverified.</div>}
          {pdfError && <div>{pdfError}</div>}
        </div>
      )}
      <div
        ref={gridRef}
        className="relative"
        style={{
          width: `${gridCols * cellSize}px`,
          height: `${gridRows * cellSize}px`,
        }}
      >
        {elements.map((el) => (
          <div
            key={el.id}
            className="absolute"
            style={{
              left: `${el.gridX * cellSize}px`,
              top: `${el.gridY * cellSize}px`,
              width: `${el.gridW * cellSize}px`,
              height: `${el.gridH * cellSize}px`,
            }}
          >
            <ErrorBoundary name={`report-el-${el.id}`}>
              <ReportElementView
                element={el}
                variables={variables}
                resolvedValues={resolvedValues}
                allWidgets={allWidgets}
              />
            </ErrorBoundary>
          </div>
        ))}
      </div>
    </div>
  )
}
