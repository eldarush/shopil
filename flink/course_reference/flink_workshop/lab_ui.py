"""Readable Hebrew notebook output. No network or infrastructure side effects."""
from __future__ import annotations

from html import escape
from pathlib import Path
import json

import pandas as pd
from IPython.display import HTML, display

STYLE = '''
<style>
.flink-lab {direction:rtl;text-align:right;box-sizing:border-box;max-width:100%;
 background:#f8fafc;color:#112f43;border-right:5px solid #008b9a;
 padding:18px 22px;margin:12px 0;font-family:Arial,"Noto Sans Hebrew",sans-serif;
 font-size:17px;line-height:1.7;overflow-wrap:anywhere;}
.flink-lab h2 {font-size:23px;line-height:1.35;margin:0 0 9px;color:#112f43;}
.flink-lab p {margin:5px 0;}
.flink-lab .scroll {overflow:auto;max-width:100%;}
.flink-lab table {border-collapse:collapse;font-size:15px;min-width:70%;color:#112f43;background:#fff;}
.flink-lab th {background:#123248;color:white;padding:8px 12px;text-align:right;}
.flink-lab td {padding:7px 12px;border-bottom:1px solid #d7e0e7;}
.flink-lab tr:nth-child(even) td {background:#edf3f6;}
.flink-lab code {direction:ltr;unicode-bidi:isolate;background:#e2e8f0;color:#112f43;padding:2px 5px;}
.flink-lab .ltr {direction:ltr;text-align:left;unicode-bidi:isolate;}
</style>'''


def note(title: str, body: str):
    display(HTML(STYLE + '<section class="flink-lab"><h2>' + escape(str(title))
                 + '</h2><p>' + escape(str(body)).replace('\n','<br>') + '</p></section>'))


def show_table(df, title: str, subtitle: str = ''):
    frame = df if isinstance(df,pd.DataFrame) else pd.DataFrame(df)
    html = frame.to_html(index=False,escape=True,border=0)
    display(HTML(STYLE + '<section class="flink-lab"><h2>' + escape(str(title)) + '</h2><p>'
                 + escape(str(subtitle)) + '</p><div class="scroll ltr">' + html + '</div></section>'))
    return None


def show_phase_input(events, phase):
    df=events if isinstance(events,pd.DataFrame) else pd.DataFrame(events)
    result=df.loc[df['phase'].astype(str).eq(str(phase))].copy()
    show_table(result, f'קלט שלב {phase}', 'נתונים מדומים לתרגול. זמן האירוע מוצג ב־UTC.')


def show_results(df, title='תוצאות החלונות', subtitle='תוצאות שהתקבלו מההרצה. סדר השורות אינו חלק מחוזה התוצאה.'):
    frame=df if isinstance(df,pd.DataFrame) else pd.DataFrame(df)
    show_table(frame,title,subtitle)
    if frame.empty or not {'wiki','edits'}.issubset(frame.columns):
        return None
    import matplotlib.pyplot as plt
    fig,ax=plt.subplots(figsize=(5.6,4.2),layout='constrained')
    labels=[]
    for _,row in frame.iterrows():
        start=str(row.get('window_start',''))
        if len(start)>=16:start=start[11:16]
        labels.append(str(row['wiki'])+'\n'+start)
    ax.bar(labels,pd.to_numeric(frame['edits']),color=['#008b9a' if str(v)=='enwiki' else '#d9608c' for v in frame['wiki']])
    ax.set_ylabel('Non-bot edits',fontsize=12);ax.set_xlabel('Wiki and window start (UTC)',fontsize=12)
    ax.set_title('Completed event-time windows',fontsize=13);ax.set_ylim(bottom=0)
    ax.tick_params(axis='both',labelsize=12)
    ax.yaxis.get_major_locator().set_params(integer=True)
    ax.spines[['top','right']].set_visible(False);ax.grid(axis='y',alpha=.2);ax.set_axisbelow(True)
    display(fig);plt.close(fig)


def show_workflow(mode):
    if str(mode).lower()=='cloud':
        rows=[['מקור','input/events.csv'],['הפעלה','Notebook + Flink Cloud REST'],['עיבוד','Flink SQL על טבלת Kafka'],['תוצר','תוצאות חלונות תחת Output/cloud']]
    else:
        rows=[['מקור','input/events.csv'],['הפעלה','Notebook + SQL Gateway'],['עיבוד','Kafka + Flink ב־Docker'],['תוצר','Topic תוצאות וקבצים תחת Output/docker']]
    show_table(pd.DataFrame(rows,columns=['שלב','רכיב']), 'מסלול הנתונים')


def validate_expected_contract(root: str | Path):
    """Independent arithmetic check of authored inputs, not evidence of a live Flink run."""
    root=Path(root)
    df=pd.read_csv(root/'input/events.csv',dtype={'event_id':str,'wiki':str})
    bot=df['bot'].astype(str).str.lower().eq('true')
    chosen=df.loc[~bot & df['phase'].ne('LATE')].copy()
    chosen['window_start']=pd.to_datetime(chosen['event_time']).dt.floor('min')
    chosen=chosen.loc[chosen['window_start']<pd.Timestamp('2026-01-01 10:02:00')]
    actual=chosen.groupby(['window_start','wiki']).size().to_dict()
    expected=json.loads((root/'input/expected_windows.json').read_text(encoding='utf-8'))
    target={(pd.Timestamp(r['window_start']),r['wiki']):int(r['edits']) for r in expected}
    if actual!=target:raise ValueError('Input and expected-results contract differ.')
    return {'input_rows':len(df),'completed_window_rows':len(expected),'arithmetic':'passed','live_flink_execution':False}
