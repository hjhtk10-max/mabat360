# -*- coding: utf-8 -*-
import json, time, threading, ssl, re, html, hashlib, webbrowser, os
from pathlib import Path
from urllib.request import urlopen, Request
from urllib.parse import urlencode, urlsplit, parse_qs
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
TLS=ssl.create_default_context()
TLS.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
DATA_DIR=Path(os.environ.get('DATA_DIR',str(Path(__file__).parent)))
DATA_DIR.mkdir(parents=True,exist_ok=True)
STORE=DATA_DIR/'news_cache_v4.json'
FEEDS=[('Global Voices','https://globalvoices.org/feed/','world'),('Global Voices Israel','https://globalvoices.org/-/world/middle-east-north-africa/israel/feed/','israel'),('Global Voices Politics','https://globalvoices.org/-/topics/politics/feed/','politics'),('Global Voices MENA','https://globalvoices.org/-/world/middle-east-north-africa/feed/','world')]
FEEDS += [('Global Voices '+c,'https://globalvoices.org/-/topics/'+slug+'/feed/',c) for c,slug in [('economy','economics'),('tech','technology'),('religion','religion'),('sport','sport'),('science','science'),('security','war-conflict')]]
# Additional feeds are headline-only: no copying third-party articles or images.
for name,query,cat in [('ישראל','ישראל','israel'),('פוליטיקה','פוליטיקה ישראל','politics'),('ביטחון','חדשות ביטחון','security'),('כלכלה','כלכלה ישראל','economy'),('טכנולוגיה','טכנולוגיה','tech'),('יהדות','חדשות יהדות','religion'),('מקומי','חדשות מקומיות ישראל','local'),('מזג אוויר','תחזית מזג אוויר ישראל','weather'),('מדע','מדע','science'),('ספורט','חדשות ספורט','sport'),('כדורגל ישראלי','ליגת העל כדורגל','football_il'),('כדורגל עולמי','כדורגל ליגת האלופות','football_world'),('כדורסל','כדורסל','basketball'),('אופנה וסטייל','אופנת גברים חליפות נעליים','fashion')]:
 FEEDS.append((name,'https://news.google.com/rss/search?'+urlencode({'q':query,'hl':'he','gl':'IL','ceid':'IL:he'}),cat))
FEEDS += [('BBC Sport','https://feeds.bbci.co.uk/sport/rss.xml','sport'),('BBC Football','https://feeds.bbci.co.uk/sport/football/rss.xml','football_world'),('NASA','https://www.nasa.gov/news-release/feed/','science')]
# Culture discovery: headline-only feeds, no third-party article copying.
for name,query,cat in [('קולנוע ישראלי','סרטים חדשים קולנוע','cinema'),('סדרות חדשות','סדרות חדשות טלוויזיה','series'),('מוזיקה יהודית','מוזיקה חסידית סינגל חדש','music'),('מוזיקה ישראלית','שירים חדשים אלבומים','music')]:
 FEEDS.append((name,'https://news.google.com/rss/search?'+urlencode({'q':query,'hl':'he','gl':'IL','ceid':'IL:he'}),cat))
FEEDS += [('BBC Culture','https://feeds.bbci.co.uk/news/entertainment_and_arts/rss.xml','cinema'),('Guardian Film','https://www.theguardian.com/film/rss','cinema'),('Guardian Television','https://www.theguardian.com/tv-and-radio/rss','series'),('Guardian Music','https://www.theguardian.com/music/rss','music')]
FEEDS += [('BBC World','https://feeds.bbci.co.uk/news/world/rss.xml','world'),('BBC Business','https://feeds.bbci.co.uk/news/business/rss.xml','economy'),('BBC Technology','https://feeds.bbci.co.uk/news/technology/rss.xml','tech'),('Guardian World','https://www.theguardian.com/world/rss','world'),('Guardian Science','https://www.theguardian.com/science/rss','science'),('Guardian Technology','https://www.theguardian.com/technology/rss','tech'),('UN News','https://news.un.org/feed/subscribe/en/news/all/rss.xml','world')]
FEEDS += [('Global Voices '+label,'https://globalvoices.org/-/topics/'+slug+'/feed/',cat) for label,slug,cat in [('Culture','arts-culture','world'),('Education','education','world'),('Environment','environment','science'),('Health','health','science'),('Media','media-journalism','world'),('Music','music','music')]]
LOCK=threading.RLock(); STATUS={}; BUSY=threading.Lock()
try: DB=json.loads(STORE.read_text(encoding='utf-8'))
except Exception: DB={}
class Text(HTMLParser):
 def __init__(self): super().__init__(); self.parts=[]; self.images=False; self.skip=0; self.figures=[]; self.figure=None
 def handle_starttag(self,t,a):
  if t in ('script','style'): self.skip+=1
  if t in ('img','picture'): self.images=True
  if t=='figure': self.figure={'urls':[], 'text':[]}
  if t=='img' and self.figure is not None:
   attrs=dict(a); self.figure['urls'].append(attrs.get('src',''))
  if t in ('p','br','div','li','h2','h3','blockquote'): self.parts.append('\n')
 def handle_endtag(self,t):
  if t=='figure' and self.figure is not None:
   self.figures.append(self.figure);self.figure=None
  if t in ('script','style'): self.skip=max(0,self.skip-1)
  if t in ('p','div','li','blockquote'): self.parts.append('\n')
 def handle_data(self,s):
  if not self.skip:self.parts.append(s)
  if self.figure is not None:self.figure['text'].append(s)
 def result(self):return [' '.join(p.split()) for p in ''.join(self.parts).splitlines() if p.strip()]
def get(url):
 with urlopen(Request(url,headers={'User-Agent':'OpenNewsLocalReader/3.0'}),context=TLS,timeout=15) as r:return r.read(5000000)
def save():
 with LOCK:
  tmp=STORE.with_suffix('.tmp');tmp.write_text(json.dumps(DB,ensure_ascii=False),encoding='utf-8');tmp.replace(STORE)
# Persistent segment cache; successful segments survive partial failures.
TR_STORE=STORE.with_name('news_translation_segments.json')
try: TR_CACHE=json.loads(TR_STORE.read_text(encoding='utf-8'))
except Exception: TR_CACHE={}
TR_LOCK=threading.RLock()
def tr(s):
 if not s or not re.search(r'[A-Za-z]',s):return s
 if re.search('[א-ת]',s) and len(re.findall('[א-ת]',s))>len(re.findall('[A-Za-z]',s)):return s
 if len(s.encode())>450:return ' '.join(tr(c) for c in chunks(s))
 with TR_LOCK:
  if s in TR_CACHE:return TR_CACHE[s]
 errors=[]
 for attempt in range(2):
  for provider in ('Google','MyMemory'):
   try:
    if provider=='Google':
     u='https://translate.googleapis.com/translate_a/single?'+urlencode({'client':'gtx','sl':'auto','tl':'he','dt':'t','q':s})
     d=json.loads(get(u));t=''.join(x[0] for x in d[0] if x and isinstance(x[0],str))
    else:
     u='https://api.mymemory.translated.net/get?'+urlencode({'q':s,'langpair':'en|he'})
     d=json.loads(get(u))
     if str(d.get('responseStatus'))!='200':raise ValueError(str(d.get('responseDetails','HTTP '+str(d.get('responseStatus')))))
     t=html.unescape(d['responseData']['translatedText'])
    if not re.search('[א-ת]',t):raise ValueError('לא התקבל תרגום בעברית')
    with TR_LOCK:
     TR_CACHE[s]=t
     tmp=TR_STORE.with_suffix('.tmp');tmp.write_text(json.dumps(TR_CACHE,ensure_ascii=False),encoding='utf-8');tmp.replace(TR_STORE)
    return t
   except Exception as ex:errors.append(provider+': '+str(ex))
  if attempt==0:time.sleep(1)
 raise RuntimeError(' | '.join(errors))
def chunks(s):
 while len(s.encode())>450:
  n=450
  while len(s[:n].encode())>450:n-=1
  k=s.rfind(' ',0,n);n=k if k>0 else n
  yield s[:n];s=s[n:].strip()
 if s:yield s
def parse(raw,name,cat):
 rows=[]
 for i in ET.fromstring(raw).findall('./channel/item')[:15]:
  link=i.findtext('link','');title=i.findtext('title','');author=i.findtext('{http://purl.org/dc/elements/1.1/}creator','')
  if not title or urlsplit(link).scheme!='https':continue
  opened=urlsplit(link).hostname in ('globalvoices.org','www.globalvoices.org')
  if not opened:
   rows.append(dict(id=hashlib.sha256(link.encode()).hexdigest()[:24],link=link,title=title,author='',source=i.findtext('source') or name,cats=[cat],stamp=0,parts=[],images=False,full=False,figures=[],headline=True))
   try:rows[-1]['stamp']=parsedate_to_datetime(i.findtext('pubDate','')).timestamp()
   except Exception:pass
   continue
  content=i.findtext('{http://purl.org/rss/1.0/modules/content/}encoded','');p=Text();p.feed(content or i.findtext('description',''))
  try:stamp=parsedate_to_datetime(i.findtext('pubDate','')).timestamp()
  except Exception:stamp=0
  rows.append(dict(id=hashlib.sha256(link.encode()).hexdigest()[:24],link=link,title=title,author=author,source=name,cats=[cat],stamp=stamp,parts=p.result(),images=p.images or any('thumbnail' in x.tag or 'enclosure' in x.tag for x in i),full=bool(content and p.result() and not re.search(r'(?i)all rights reserved|no republication|do not republish',content)),figures=p.figures))
 return rows
def refresh():
 if not BUSY.acquire(False):return
 try:
  def one(f):
   name,url,cat=f
   try:
    rows=parse(get(url),name,cat)
    with LOCK:
     for r in rows:
      old=DB.get(r['id'],{});r['cats']=sorted(set(old.get('cats',[])+r['cats']))
      if old.get('title')==r['title']:r['he']=old.get('he','')
      if old.get('parts')==r['parts']:r['translated']=old.get('translated',[])
      DB[r['id']]=r
     if len(DB)>1500:
      for key in sorted(DB,key=lambda k:DB[k]['stamp'])[:-1500]:DB.pop(key,None)
     STATUS[name]=str(len(rows))+' ידיעות';save()
   except Exception as e:STATUS[name]=str(e)
  with ThreadPoolExecutor(max_workers=8) as pool:list(pool.map(one,FEEDS))
  for r in sorted(list(DB.values()),key=lambda x:-x['stamp']):
   if not r.get('he'):
    try:r['he']=tr(r['title']);STATUS['תרגום']='פעיל';save()
    except Exception as e:STATUS['תרגום']=str(e);continue
 finally:BUSY.release()
def loop():
 while True:refresh();time.sleep(300)
TRANSLATION_LOCK=threading.RLock()
PROGRESS={}
PARTIAL={}
def article(r,strict=False):
 with TRANSLATION_LOCK:
  if r.get('translated') and r.get('he'):return r['translated']
  cached=PARTIAL.get(r['id'])
  if cached and cached[0]==r['parts'] and time.time()-cached[1]<120:return cached[2]
  texts=[r['title']]+r['parts']; total=len(texts); done=0; errors=[]; result=list(texts)
  PROGRESS[r['id']]={'done':0,'total':total,'state':'מתרגם'}
  def paragraph(p):return ' '.join(tr(c) for c in chunks(p))
  from concurrent.futures import as_completed
  with ThreadPoolExecutor(max_workers=3) as pool:
   futures={pool.submit(paragraph,p):i for i,p in enumerate(texts)}
   for f in as_completed(futures):
    i=futures[f]
    try:result[i]=f.result();done+=1
    except Exception as ex:errors.append(str(ex))
    PROGRESS[r['id']]={'done':done,'total':total,'state':'מתרגם'}
  if errors:
   if result[0]!=texts[0]:r['he']=result[0]
   PROGRESS[r['id']]={'done':done,'total':total,'state':'תרגום חלקי'}
   STATUS['תרגום']=errors[0]
   if strict:raise RuntimeError(f'תורגמו {done} מתוך {total} קטעים. '+errors[0])
   PARTIAL[r['id']]=(list(r['parts']),time.time(),result[1:])
   return result[1:]
  r['he']=result[0];r['translated']=result[1:];save()
  PROGRESS[r['id']]={'done':total,'total':total,'state':'התרגום הושלם'}
  return result[1:]
FAVICON='<svg xmlns="http://www.w3.org/2000/svg" viewBox="95 0 170 170"><rect x="95" width="170" height="170" rx="28" fill="#03151d"/><defs><radialGradient id="earth"><stop stop-color="#087b95"/><stop offset="1" stop-color="#03151d"/></radialGradient></defs><circle cx="180" cy="85" r="71" fill="url(#earth)" stroke="#2dd4bf"/><g fill="none" stroke="#2dd4bf" opacity=".4"><ellipse cx="180" cy="85" rx="43" ry="71"/><ellipse cx="180" cy="85" rx="19" ry="71"/><ellipse cx="180" cy="85" rx="71" ry="35"/><path d="M109 85H251 M180 14V156"/></g><g fill="#2dd4bf" opacity=".3"><path d="M130 43L143 30 164 34 174 46 162 56 166 67 149 76 143 91 131 78 134 62 120 53Z M151 95L174 104 180 118 165 145 156 133 157 117Z M185 43L201 30 225 39 241 56 233 72 216 66 206 82 189 73 177 58Z M189 83L210 86 216 103 202 128 191 114 181 97Z"/></g><g class="orbit" fill="none" stroke="#2dd4bf" opacity=".55"><circle cx="180" cy="85" r="80" stroke-dasharray="35 12 4 12"/></g><g fill="none" stroke="#5eead4"><path d="M135 52Q180 -15 225 55Q275 90 207 115Q120 160 135 52 M135 52Q205 30 207 115 M225 55Q160 80 155 120 M135 52L38 25H0 M225 55L300 25H360 M207 115L300 150H360 M155 120L60 150H0"/></g><g fill="#a7fff1"><circle cx="135" cy="52" r="3"/><circle cx="225" cy="55" r="3"/><circle cx="207" cy="115" r="3"/><circle cx="155" cy="120" r="3"/></g><text x="180" y="100" text-anchor="middle" fill="white" font-size="43" font-weight="bold">360°</text></svg>'
PAGE='<!doctype html><html lang="he" dir="rtl"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>מבט 360°</title><link rel="icon" type="image/svg+xml" href="/favicon.svg?v=2"><meta property="og:title" content="מבט 360°"><meta property="og:image" content="https://mabat360.onrender.com/favicon.svg"><style>body{background:#080d18;color:white;font:17px Arial;margin:0}header{text-align:center;background:#142039;padding:25px;border-bottom:3px solid #e53945}main{max-width:900px;margin:auto;padding:20px}button{background:#243650;color:white;border:1px solid #53647c;padding:12px;border-radius:8px;cursor:pointer;font:inherit;margin:3px}button.active{background:#bd2639}article{background:#142039;padding:16px;border-bottom:1px solid #34445a;cursor:pointer}small{display:block;color:#b5c5dd;margin-top:8px}dialog{background:#142039;color:white;width:min(760px,85vw);max-height:85vh;overflow:auto;border:1px solid #53647c}p{line-height:1.8}a{color:#9acaff}body{--panel:#142039;background:linear-gradient(135deg,#080d18,#172b49);min-height:100vh}header{background:linear-gradient(120deg,#132a50,#365b91,#9e263c);border-bottom:4px solid #e9b84c}header h1{font-size:clamp(24px,4vw,44px);margin:0 0 10px}main{max-width:1200px}nav{display:flex;flex-wrap:wrap;gap:5px}#items{display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:12px}article{border:1px solid #53647c;border-radius:14px;min-height:100px;transition:transform .15s;box-shadow:0 4px 14px #0003}article:hover{transform:translateY(-3px);border-color:#e9b84c}article:first-child{border-top:4px solid #e9b84c}input,select{padding:10px;border-radius:8px;font:inherit;max-width:100%}#ticker{background:#b7233c;padding:12px;text-align:center;color:white}body.light{background:#eef3fa;color:#15243d}body.light article,body.light dialog{background:white;color:#15243d}body.light small{color:#435675}#tools{display:flex;flex-wrap:wrap;gap:8px;margin:14px 0}\nbody{--panel:#14243e;--muted:#a9bbd5;background:#0a1425}header{text-align:right;padding:28px max(24px,calc((100vw - 1380px)/2));background:linear-gradient(115deg,#0b1830,#254b78);color:white}header h1{color:#f7d68a}header .brandline{font-size:13px;letter-spacing:2px;color:#d7e4f6}main{max-width:1380px}nav{padding:12px 0;border-bottom:1px solid #52627b}nav button{border:0;background:var(--panel);padding:9px 14px}#ticker{text-align:right;padding:14px 5%;background:#b91f36;font-weight:bold}.layout{display:grid;grid-template-columns:minmax(0,3fr) minmax(240px,1fr);gap:22px}.side{display:grid;gap:14px;align-content:start}.side section{background:var(--panel);border-radius:14px;padding:18px;border-top:3px solid #e9b84c}.side h3{margin:0 0 12px}.side button{display:block;width:100%;text-align:right;font-size:14px;margin:5px 0}.side .sports{border-color:#35b889}.side .weather{border-color:#56a7ff}.side .politics{border-color:#e75b72}#items{grid-template-columns:repeat(2,minmax(0,1fr));align-content:start}article{overflow:hidden;position:relative;background:var(--panel);padding:0;min-height:170px;border:1px solid #40536e}article .copy{padding:16px}article .visual{height:100px;background:linear-gradient(125deg,var(--accent),#14243e);display:flex;align-items:center;justify-content:center;font-size:42px;color:white}article .visual img{width:100%;height:100%;object-fit:cover}article .tag{font-size:12px;color:var(--accent);font-weight:bold;margin-bottom:8px}article .headline{font-size:19px;font-weight:bold;line-height:1.5}article.lead{grid-column:1/-1}article.lead .visual{height:210px;font-size:76px}article.lead .headline{font-size:clamp(23px,3vw,34px)}article .star{float:left;padding:4px 10px}#status{color:var(--muted)}body.light{--panel:white;--muted:#435675}body.light nav button,body.light .side button{color:#15243d;background:#e5edf8}body.light nav button.active{color:white;background:#bd2639}@media(max-width:800px){.layout{grid-template-columns:1fr}.side{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:500px){#items,.side{grid-template-columns:1fr}main{padding:12px}article.lead .visual{height:140px}}\nheader{position:relative;overflow:hidden;text-align:center;background:radial-gradient(ellipse at center,#08434d,#03151d 65%);border-bottom:2px solid #2dd4bf;padding:18px 12px;color:#e6fffb}header h1{color:#2dd4bf;margin:0;font-size:clamp(30px,5vw,48px)}header .brandline{color:#8ee8dc;letter-spacing:3px;font-size:11px}.globe{display:block;width:min(460px,95%);height:155px;margin:auto}.orbit{transform-origin:180px 85px;animation:orbit 28s linear infinite}@keyframes orbit{to{transform:rotate(360deg)}}@media(prefers-reduced-motion:reduce){.orbit{animation:none}}#ticker{background:#b91630;min-height:24px}nav{align-items:center}nav button.active{background:#087b95;color:white}#moreCats{position:relative}#moreCats summary{cursor:pointer;padding:10px 14px;background:#173c4a;color:#d5fffa;border-radius:8px}#extraCats{display:flex;flex-wrap:wrap;gap:4px;padding:8px;background:var(--panel);border-radius:8px}body{background:#071820}article:hover{border-color:#2dd4bf}header{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:4px max(12px,calc((100vw - 1380px)/2));text-align:right;background:radial-gradient(ellipse at right,#08434d,#03151d 65%)}.brand{display:flex;align-items:center;gap:10px}.brandcopy{white-space:nowrap}.globe{width:110px;height:82px;margin:0;flex-shrink:0}header h1{font-size:clamp(23px,3vw,34px)}header .brandline{font-size:9px;letter-spacing:1px}.headtools{display:flex;gap:4px}.headtools button{padding:7px;background:#102c38;border-color:#176578}#nav{display:flex;flex-wrap:nowrap;gap:5px;padding:6px 0;overflow-x:auto;align-items:stretch}#nav>button,#moreCats summary{flex:1 0 auto;white-space:nowrap;background:#102c38;color:#e2e8f0;border:1px solid #24505e;border-bottom:2px solid var(--navaccent,#2dd4bf);border-radius:7px;margin:0;padding:7px 12px;font-size:13px;text-align:center}#nav>button span{display:block;color:var(--navaccent);font-size:17px;margin-bottom:3px}#nav button.active{background:#16434b;color:#5eead4}#moreCats{flex-shrink:0}#moreCats summary{height:100%;box-sizing:border-box;list-style:none}#extraCats{position:fixed;z-index:20;right:12px;left:12px;max-width:650px;margin:auto;display:flex;flex-wrap:wrap;box-shadow:0 8px 24px #0008;border:1px solid #24505e}#ticker{padding:8px 3%;font-size:14px;min-height:20px}body.light #nav>button{background:#e5edf8;color:#15243d}body.light #nav>button.active{background:#16434b;color:white}@media(max-width:500px){.globe{width:75px;height:65px}.headtools button{padding:5px}.brand{gap:4px}header .brandline{letter-spacing:0}#nav>button{padding:6px 10px}}#tools{display:flex;align-items:center;gap:7px;margin:10px 0;padding:9px;background:#0a222d;border:1px solid #24505e;border-radius:10px;flex-wrap:wrap}#tools .searchbox{display:flex;align-items:center;gap:8px;flex:1 1 220px;min-width:0;background:#071820;border:1px solid #24505e;border-radius:7px;padding:0 10px;color:#5eead4}#tools input{flex:1;width:0;min-width:0;border:0;background:transparent;color:inherit;outline:none;padding:10px 0}#tools input::placeholder{color:#a1bfc7}#tools select,#tools button{box-sizing:border-box;min-height:40px;background:#102c38;color:#e2e8f0;border:1px solid #24505e;border-radius:7px;padding:8px 10px;margin:0;font-size:13px}#tools select{max-width:200px}#tools button:hover,#tools select:hover{border-color:#2dd4bf;color:#5eead4}#tools :focus-visible,#tools .searchbox:focus-within{outline:2px solid #2dd4bf;outline-offset:2px}#tools .refresh{color:#5eead4}body.light #tools{background:#e4f1f4}body.light #tools .searchbox,body.light #tools select,body.light #tools button{background:white;color:#16434b}body.light #tools input::placeholder{color:#526b75}@media(max-width:650px){#tools .searchbox{flex-basis:100%}#tools select{flex:1;max-width:100%;min-width:0}#tools button{flex:0 0 auto}}#tools{gap:8px;padding:9px;background:#071820}#tools .searchbox{background:#102c38;border-color:#245b78;border-radius:10px;color:#38bdf8}#tools .searchbox input{color:#e2e8f0}#tools .filter{display:flex;align-items:center;gap:5px;border:1px solid var(--edge);background:var(--bg);color:var(--fg);border-radius:10px;padding:0 8px;min-width:0}#tools .filter select{background:transparent;color:inherit;border:0;padding-inline:3px;max-width:175px}#tools .filter option{background:#102c38;color:#e2e8f0}#tools .sources{--bg:#123a65;--fg:#bfdbfe;--edge:#285a90}#tools .dates{--bg:#392653;--fg:#e9d5ff;--edge:#65458c}#tools button.refresh{background:#164334;color:#86efac;border-color:#28694c}#tools button.fontctl{background:#4a351d;color:#fde68a;border-color:#80602d}#tools button.viewctl{background:#253b46;color:#99f6e4;border-color:#38636b}#tools button{border-radius:10px}#tools button:hover,#tools .filter:hover{filter:brightness(1.2)}body.light #tools .filter select{background:transparent;color:inherit}body.light #tools .searchbox input{color:#16434b}@media(max-width:650px){#tools .filter{flex:1}#tools .filter select{width:100%;max-width:100%}}body.feedmode #items{display:block}body.feedmode #items article{display:block;min-height:0;margin:0;border-radius:0;padding:8px 12px}body.feedmode #items .visual{display:none}body.feedmode #items .copy{padding:4px}body.feedmode #items .headline{font-size:16px}body.feedmode #items .lead{grid-column:auto}</style><header><div class="brand"><svg class="globe" viewBox="0 0 360 170" aria-hidden="true"><defs><radialGradient id="earth"><stop stop-color="#087b95"/><stop offset="1" stop-color="#03151d"/></radialGradient></defs><circle cx="180" cy="85" r="71" fill="url(#earth)" stroke="#2dd4bf"/><g fill="none" stroke="#2dd4bf" opacity=".4"><ellipse cx="180" cy="85" rx="43" ry="71"/><ellipse cx="180" cy="85" rx="19" ry="71"/><ellipse cx="180" cy="85" rx="71" ry="35"/><path d="M109 85H251 M180 14V156"/></g><g fill="#2dd4bf" opacity=".3"><path d="M130 43L143 30 164 34 174 46 162 56 166 67 149 76 143 91 131 78 134 62 120 53Z M151 95L174 104 180 118 165 145 156 133 157 117Z M185 43L201 30 225 39 241 56 233 72 216 66 206 82 189 73 177 58Z M189 83L210 86 216 103 202 128 191 114 181 97Z"/></g><g class="orbit" fill="none" stroke="#2dd4bf" opacity=".55"><circle cx="180" cy="85" r="80" stroke-dasharray="35 12 4 12"/></g><g fill="none" stroke="#5eead4"><path d="M135 52Q180 -15 225 55Q275 90 207 115Q120 160 135 52 M135 52Q205 30 207 115 M225 55Q160 80 155 120 M135 52L38 25H0 M225 55L300 25H360 M207 115L300 150H360 M155 120L60 150H0"/></g><g fill="#a7fff1"><circle cx="135" cy="52" r="3"/><circle cx="225" cy="55" r="3"/><circle cx="207" cy="115" r="3"/><circle cx="155" cy="120" r="3"/></g><text x="180" y="100" text-anchor="middle" fill="white" font-size="43" font-weight="bold">360°</text></svg><div class="brandcopy"><h1>מבט 360°</h1><div>כל העולם מחובר</div><div class="brandline">GLOBAL NEWS NETWORK</div></div></div><div class="headtools"><button onclick="document.getElementById(\'account\').showModal()">G | התחברות</button><button title="חיפוש" onclick="document.getElementById(\'search\').focus()">⌕</button><button title="מועדפים" onclick="document.querySelector(\'[data-cat=fav]\').click()">★</button><button title="מצב בהיר או כהה" onclick="document.body.classList.toggle(\'light\')">☀</button></div></header><div id="ticker">מבזקים אחרונים</div><main><nav id="nav"></nav><div id="tools"><label class="searchbox"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="10" cy="10" r="6"/><path d="m15 15 6 6"/></svg><input id="search" aria-label="חיפוש כתבות" placeholder="חיפוש כתבות..." oninput="render()"></label><label class="filter sources"><span aria-hidden="true">◎</span><select aria-label="מקורות חדשות" id="sources" onchange="render()"><option value="">כל המקורות</option></select></label><label class="filter dates"><span aria-hidden="true">▦</span><select aria-label="סינון לפי תאריך" id="date" onchange="render()"><option value="0">כל התאריכים</option><option value="1">יממה אחרונה</option><option value="7">שבוע אחרון</option></select></label><button class="viewctl" onclick="document.body.classList.toggle(\'light\')">☀ מצב בהיר / כהה</button><button class="fontctl" onclick="document.body.style.fontSize=\'20px\'">א+</button><button class="fontctl" onclick="document.body.style.fontSize=\'17px\'">א−</button><button class="refresh" onclick="load()">↻ רענן</button></div><button id="viewSwitch" onclick="switchView()">☰ תצוגת מבזקים</button><button id="submitPost" hidden onclick="e(\'admin\').showModal()">העלאת כתבה</button><p id="status"></p><div class="layout"><div id="items"></div><aside class="side"><section class="sports"><h3>⚽ עדכוני ספורט</h3><div id="sportSide"></div></section><section class="weather"><h3>☀ מזג האוויר</h3><div id="weatherSide"></div></section><section class="politics"><h3>🏛 הזירה הפוליטית</h3><div id="politicsSide"></div></section><section><h3>📖 עולם היהדות</h3><div id="religionSide"></div></section></aside></div><details><summary>מצב חיבור למקורות</summary><pre id="diag" style="white-space:pre-wrap"></pre></details></main><dialog id="reader"><button onclick="reader.close()">חזרה ×</button><h2 id="heading"></h2><button id="pdfButton" hidden>הורד PDF</button><p id="pdfStatus" role="status"></p><div id="body"></div><a id="source">מקור ורישיון</a></dialog><dialog id="account"><h2>החשבון שלי</h2><p>התחברות אופציונלית באמצעות Google</p><button onclick="location.href=\'/login\'">G | התחברות באמצעות Google</button><button onclick="account.close()">המשך ללא התחברות</button></dialog><dialog id="admin"><h2>שליחת כתבה לבדיקה</h2><input id="newTitle" placeholder="כותרת"><select id="postKind"><option value="israel">חדשות בארץ</option><option value="breaking">מבזק</option><option value="tweets">ציוץ מורשה</option><option value="world">בעולם</option><option value="politics">פוליטיקה</option><option value="economy">כלכלה</option><option value="religion">יהדות</option><option value="tech">טכנולוגיה</option><option value="cinema">קולנוע</option><option value="series">סדרות</option><option value="music">מוזיקה</option></select><input id="tweetUrl" placeholder="קישור לציוץ (לציוצים בלבד)"><input id="tweetPermission" placeholder="אסמכתה להרשאת העתקה (לציוצים בלבד)"><label><input type="checkbox" id="rights"> אני בעל הזכויות או בעל הרשאה לפרסום, ללא מידע אישי של אחרים</label><textarea id="newBody" placeholder="תוכן הכתבה"></textarea><button onclick="publishDemo()">שליחה לבדיקה</button><button onclick="admin.close()">סגירה</button></dialog><div style="text-align:center;padding:8px;background:#16434b">מבט 360° — עדכונים ממקורות החדשות</div><script>let cat=\'all\',rows=[];function switchView(){let v=document.body.classList.toggle(\'feedmode\');localStorage.setItem(\'feedmode\',v?\'1\':\'0\');e(\'viewSwitch\').textContent=v?\'▦ תצוגת כרטיסים\':\'☰ תצוגת מבזקים\'};const e=id=>document.getElementById(id);const extra=document.createElement(\'details\');extra.id=\'moreCats\';extra.innerHTML=\'<summary>עוד קטגוריות</summary><div id="extraCats"></div>\';for(const [k,v] of Object.entries({all:\'ראשי\',full:\'כתבות מלאות\',tweets:\'ציוצים\',israel:\'חדשות בארץ\',world:\'חדשות בעולם\',politics:\'פוליטיקה\',breaking:\'מבזקים\',security:\'ביטחון\',economy:\'כלכלה\',tech:\'טכנולוגיה\',religion:\'יהדות\',local:\'מקומי\',weather:\'מזג אוויר\',science:\'מדע\',sport:\'ספורט\',football_il:\'כדורגל ישראלי\',football_world:\'כדורגל עולמי\',basketball:\'כדורסל\',fashion:\'אופנה וסטייל\',cinema:\'קולנוע\',series:\'סדרות\',music:\'שירים חדשים\',fav:\'★ מועדפים\'})){let b=document.createElement(\'button\');b.dataset.cat=k;const style={all:[\'⌂\',\'#2dd4bf\'],full:[\'▤\',\'#4ade80\'],tweets:[\'𝕏\',\'#60a5fa\'],breaking:[\'●\',\'#f87171\'],israel:[\'⚑\',\'#60a5fa\'],world:[\'◎\',\'#22d3ee\'],politics:[\'▥\',\'#c084fc\'],security:[\'◈\',\'#f87171\'],economy:[\'▤\',\'#facc15\'],sport:[\'★\',\'#4ade80\']}[k];if(style){const icon=document.createElement(\'span\');icon.textContent=style[0];icon.setAttribute(\'aria-hidden\',\'true\');b.style.setProperty(\'--navaccent\',style[1]);b.append(icon,document.createTextNode(v));}else b.textContent=v;if(k===\'all\')b.classList.add(\'active\');b.onclick=()=>{extra.open=false;cat=k;for(const x of e(\'nav\').querySelectorAll(\'button\'))x.classList.toggle(\'active\',x===b);limit=36;render()};if([\'all\',\'full\',\'breaking\',\'israel\',\'world\',\'politics\',\'security\',\'economy\',\'sport\',\'cinema\',\'series\',\'music\'].includes(k))e(\'nav\').append(b);else extra.querySelector(\'div\').append(b)}e(\'nav\').append(extra);let fav=new Set(JSON.parse(localStorage.getItem(\'newsFav\')||\'[]\'));let limit=36;const themes={cinema:[\'קולנוע\',\'🎬\',\'#c084fc\'],series:[\'סדרות\',\'📺\',\'#60a5fa\'],music:[\'שירים חדשים\',\'♫\',\'#4ade80\'],israel:[\'ישראל\',\'🇮🇱\',\'#3989df\'],world:[\'עולם\',\'🌍\',\'#527cbd\'],politics:[\'פוליטיקה\',\'🏛\',\'#e75b72\'],security:[\'ביטחון\',\'🛡\',\'#b78b50\'],economy:[\'כלכלה\',\'📊\',\'#35b889\'],tech:[\'טכנולוגיה\',\'💻\',\'#9274dc\'],religion:[\'יהדות\',\'📖\',\'#d5a847\'],local:[\'מקומי\',\'🏙\',\'#52a5ad\'],weather:[\'מזג אוויר\',\'☀\',\'#56a7ff\'],science:[\'מדע\',\'🔬\',\'#9274dc\'],sport:[\'ספורט\',\'🏆\',\'#35b889\'],football_il:[\'כדורגל ישראלי\',\'⚽\',\'#35b889\'],football_world:[\'כדורגל עולמי\',\'⚽\',\'#35b889\'],basketball:[\'כדורסל\',\'🏀\',\'#e68b45\'],fashion:[\'אופנה וסטייל\',\'👔\',\'#b78aeb\']};function sidebars(){for(const [id,cats] of [[\'sportSide\',[\'sport\',\'football_il\',\'football_world\',\'basketball\']],[\'weatherSide\',[\'weather\']],[\'politicsSide\',[\'politics\']],[\'religionSide\',[\'religion\']]]){const el=e(id);el.replaceChildren();const list=rows.filter(r=>r.cats.some(c=>cats.includes(c))).slice(0,3);if(!list.length)el.textContent=\'ממתין לעדכונים\';for(const r of list){const b=document.createElement(\'button\');b.textContent=r.he||r.title;if(r.full)b.onclick=()=>openItem(r);else b.disabled=true;el.append(b)}}}function render(){e(\'items\').replaceChildren();if(cat===\'tweets\'&&!rows.some(r=>r.cats.includes(\'tweets\'))){e(\'items\').textContent=\'אין כרגע ציוצים עם הרשאת העתקה מתועדת.\';return;}for(const r of rows.filter(r=>(cat===\'all\'||cat===\'breaking\'||(cat===\'full\'?r.full===true&&!r.cats.includes(\'tweets\'):cat===\'fav\'?fav.has(r.id):r.cats.includes(cat)||(cat===\'sport\'&&r.cats.some(c=>[\'football_il\',\'football_world\',\'basketball\'].includes(c)))))&&(!e(\'search\').value||((r.he||\'\')+\' \'+r.title).toLowerCase().includes(e(\'search\').value.toLowerCase()))&&(!e(\'sources\').value||r.source===e(\'sources\').value)&&(!+e(\'date\').value||r.stamp>Date.now()/1000-86400*+e(\'date\').value)).slice(0,limit)){let a=document.createElement(\'article\'),s=document.createElement(\'small\');const theme=themes[r.cats.find(c=>themes[c])]||[\'חדשות\',\'📰\',\'#d5a847\'];a.style.setProperty(\'--accent\',theme[2]);if(!e(\'items\').children.length&&cat===\'all\')a.classList.add(\'lead\');const visual=document.createElement(\'div\');visual.className=\'visual\';visual.textContent=theme[1];const copy=document.createElement(\'div\');copy.className=\'copy\';const tag=document.createElement(\'div\');tag.className=\'tag\';tag.textContent=theme[0];const headline=document.createElement(\'div\');headline.className=\'headline\';headline.textContent=r.he||r.title;copy.append(tag,headline);a.append(visual,copy);s.textContent=r.source+\' · \'+(r.stamp?new Date(r.stamp*1000).toLocaleString(\'he-IL\'):\'\')+\' · \'+(r.he?\'תרגום אוטומטי\':\'ממתין לתרגום\')+(r.images?\' · אפשרות PDF\':\'\');let f=document.createElement(\'button\');f.textContent=fav.has(r.id)?\'★\':\'☆\';f.onclick=ev=>{ev.stopPropagation();fav.has(r.id)?fav.delete(r.id):fav.add(r.id);localStorage.setItem(\'newsFav\',JSON.stringify([...fav]));render()};f.className=\'star\';copy.append(s,f);if(r.full){const btn=document.createElement(\'button\');btn.textContent=\'לכתבה המלאה\';btn.onclick=()=>openItem(r);copy.append(btn)}e(\'items\').append(a)}let more=document.createElement(\'button\');more.textContent=\'הצג עוד\';more.onclick=()=>{limit+=36;render()};e(\'items\').append(more)}async function load(){try{let d=await(await fetch(\'/news\')).json();const changed=JSON.stringify(rows)!==JSON.stringify(d.rows);rows=d.rows;if(!changed&&rows.length){e(\'diag\').textContent=JSON.stringify(d.status,null,2);return}sidebars();let sel=e(\'sources\'),old=sel.value;sel.replaceChildren(new Option(\'כל המקורות\',\'\'));for(const x of [...new Set(rows.map(r=>r.source))].sort())sel.add(new Option(x,x));sel.value=old;e(\'diag\').textContent=JSON.stringify(d.status,null,2);e(\'status\').textContent=rows.length?rows.length+\' ידיעות זמינות\':\'טוען מקורות; בדוק מצב חיבור\';render()}catch{e(\'status\').textContent=\'שגיאת שרת מקומי\'}}let session={};async function accountState(){session=await(await fetch(\'/session\')).json();for(const b of document.querySelectorAll(\'button\')){if(b.getAttribute(\'onclick\')?.includes(\'admin.showModal\'))b.hidden=!session.admin}if(session.user){e(\'submitPost\').hidden=false;e(\'account\').querySelector(\'p\').textContent=\'מחובר: \'+session.user;let b=document.createElement(\'button\');b.textContent=\'התנתקות\';b.onclick=async()=>{await fetch(\'/logout\',{method:\'POST\',headers:{\'X-CSRF\':session.csrf}});location.reload()};e(\'account\').append(b)}}accountState().catch(()=>{});async function publishDemo(){let t=e(\'newTitle\').value.trim(),b=e(\'newBody\').value.trim();if(!t)return;let r=await fetch(\'/publish\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\',\'X-CSRF\':session.csrf},body:JSON.stringify({title:t,body:b,kind:e(\'postKind\').value,url:e(\'tweetUrl\').value,permission:e(\'tweetPermission\').value,rights:e(\'rights\').checked})});if(!r.ok){alert(await r.text());return}e(\'admin\').close();alert(\'הכתבה נשלחה לבדיקה\');load()}let readerSeq=0;async function openItem(r){if(r.editor){e(\'heading\').textContent=r.title;e(\'body\').textContent=\'טוען...\';fetch(\'/article?id=\'+encodeURIComponent(r.id)).then(x=>x.json()).then(x=>e(\'body\').textContent=x.parts.join(\'\\n\')||\'כותרת בלבד\');e(\'pdfButton\').hidden=true;if(r.link)e(\'source\').href=r.link;else e(\'source\').removeAttribute(\'href\');e(\'reader\').showModal();return}const seq=++readerSeq;const b=e(\'pdfButton\');b.hidden=!!r.headline;b.disabled=false;e(\'pdfStatus\').textContent=\'\';b.onclick=async()=>{b.disabled=true;e(\'pdfStatus\').textContent=\'מתרגם ומכין PDF...\';const timer=setInterval(async()=>{try{let p=await(await fetch(\'/progress?id=\'+encodeURIComponent(r.id))).json();if(seq===readerSeq&&p.total)e(\'pdfStatus\').textContent=p.state+\' — \'+Math.round(100*p.done/p.total)+\'%\';}catch{}},1000);try{const res=await fetch(\'/pdf?id=\'+encodeURIComponent(r.id));if(!res.ok)throw Error(await res.text());if(!res.headers.get(\'Content-Type\')?.startsWith(\'application/pdf\'))throw Error(\'השרת לא החזיר PDF\');const blob=await res.blob();if(await blob.slice(0,5).text()!==\'%PDF-\')throw Error(\'קובץ פגום\');const url=URL.createObjectURL(new Blob([blob],{type:\'application/pdf\'}));const a=document.createElement(\'a\');a.href=url;a.download=\'article-\'+r.id+\'.pdf\';document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),600000);if(seq===readerSeq)e(\'pdfStatus\').textContent=\'הקובץ נשלח להורדה; אם התרגום נכשל, קטעים נשארו בשפת המקור\'}catch(err){if(seq===readerSeq)e(\'pdfStatus\').textContent=\'הפקת PDF נכשלה: \'+err.message}finally{clearInterval(timer);if(seq===readerSeq)b.disabled=false}};e(\'heading\').textContent=r.he||r.title;e(\'body\').textContent=\'טוען ומתרגם...\';e(\'source\').href=r.link;e(\'reader\').showModal();try{let res=await fetch(\'/article?id=\'+encodeURIComponent(r.id));if(!res.ok)throw Error(await res.text());let d=await res.json();if(seq!==readerSeq)return;e(\'body\').replaceChildren();e(\'heading\').textContent=d.title||r.title;for(const t of [d.note,...d.parts]){let p=document.createElement(\'p\');p.textContent=t;e(\'body\').append(p)}for(const item of d.images||[]){const fig=document.createElement(\'figure\'),img=document.createElement(\'img\'),cap=document.createElement(\'figcaption\');img.src=item.url;img.loading=\'lazy\';img.referrerPolicy=\'no-referrer\';img.style.maxWidth=\'100%\';img.alt=item.credit;cap.textContent=item.credit;fig.append(img,cap);e(\'body\').append(fig)}}catch(err){if(seq===readerSeq)e(\'body\').textContent=\'טעינה נכשלה: \'+err.message}}if(localStorage.getItem(\'feedmode\')===\'1\')switchView();load();setInterval(load,30000);let tick=0;setInterval(()=>{if(rows.length)e(\'ticker\').textContent=\'מבזק • \'+(rows[tick%rows.length].he||rows[tick%rows.length].title);tick++},5000)</script></html>'
def quick_summary(r):
 if not r.get('parts') or r.get('headline'):
  return {'text':'המקור מספק כותרת בלבד; אין מספיק תוכן מורשה לסיכום.','kind':'unavailable'}
 text=' '.join(r.get('translated') or r['parts'])
 sentences=re.split(r'(?<=[.!?。])\s+',text)
 excerpt=' '.join(x.strip() for x in sentences if x.strip())[:650]
 if len(text)>650:excerpt=excerpt.rsplit(' ',1)[0]+'…'
 try: excerpt=tr(excerpt)
 except Exception: pass
 return {'text':excerpt,'kind':'extract','note':'תקציר מבוסס קטעים מהתוכן המורשה, לא סיכום AI'}
def image_candidates(r):
 candidates=[]
 for f in r.get('figures',[]):
  caption=' '.join(f['text'])
  if not re.search(r'(?i)\b(?:CC BY(?:-SA)?(?: [234]\.0)?|CC0|public domain)\b',caption) or re.search(r'(?i)CC BY[- ](?:NC|ND)|all rights reserved',caption):continue
  for url in f['urls']:
   if urlsplit(url).scheme=='https' and urlsplit(url).hostname in ('globalvoices.org','www.globalvoices.org','upload.wikimedia.org'):
    candidates.append((url,caption))
 return list(dict.fromkeys(candidates))[:12]
def permitted_images(r):
 import base64
 def fetch(item):
  try:
   url,caption=item;raw=get(url)
   mime='image/jpeg' if raw.startswith(b'\xff\xd8') else 'image/png' if raw.startswith(b'\x89PNG') else None
   if not mime:return ''
   return '<figure><img src="data:'+mime+';base64,'+base64.b64encode(raw).decode()+'"><figcaption>'+html.escape(caption)+' | '+html.escape(url)+'</figcaption></figure>'
  except Exception:return ''
 with ThreadPoolExecutor(max_workers=4) as pool:return ''.join(pool.map(fetch,image_candidates(r)))
def validate_pdf(data):
 if not data.startswith(b'%PDF-') or b'%%EOF' not in data[-1024:] or b'startxref' not in data[-1024:]:
  raise RuntimeError('נוצר קובץ PDF פגום; ההורדה בוטלה')
 return data

def pdf(r,parts):
 with PDF_LOCK:
  folder=STORE.with_name('news_pdf_cache_verified');folder.mkdir(parents=True,exist_ok=True)
  key=hashlib.sha256(json.dumps([r,parts],sort_keys=True,ensure_ascii=False).encode()).hexdigest();target=folder/(key+'.pdf')
  if target.exists():
    try:return validate_pdf(target.read_bytes())
    except RuntimeError:target.unlink()

  result=validate_pdf(render_pdf(r,parts));target.write_bytes(result)
  for old in sorted(folder.glob('*.pdf'),key=lambda f:f.stat().st_mtime,reverse=True)[50:]:old.unlink(missing_ok=True)
  return result
def render_pdf(r,parts):
 # Chromium headless renders Hebrew correctly without Python packages.
 import tempfile,subprocess,shutil
 paths=[shutil.which('msedge'),shutil.which('chrome'),shutil.which('chromium')]
 for base in (os.environ.get('PROGRAMFILES',''),os.environ.get('PROGRAMFILES(X86)',''),os.environ.get('LOCALAPPDATA','')):
  for rel in ('Microsoft/Edge/Application/msedge.exe','Google/Chrome/Application/chrome.exe'):paths.append(str(Path(base)/rel))
 browser=next((p for p in paths if p and Path(p).is_file()),None)
 if not browser:raise RuntimeError('נדרש Chrome או Edge להפקת PDF')
 with tempfile.TemporaryDirectory() as d:
  h=Path(d)/'article.html';p=Path(d)/'article.pdf'
  h.write_text('<meta charset="utf-8"><html dir="rtl"><style>body{font:16px Arial;line-height:1.7}p{white-space:pre-wrap}img{max-width:100%;max-height:650px;object-fit:contain}figure{break-inside:avoid;margin:16px 0}figcaption{font-size:11px;overflow-wrap:anywhere}</style><h1>'+html.escape(r.get('he') or r['title'])+'</h1><p>'+html.escape(credit(r))+'</p>'+''.join('<p>'+html.escape(x)+'</p>' for x in parts)+permitted_images(r),encoding='utf-8')
  subprocess.run([browser,'--headless=new',*(['--no-sandbox'] if hasattr(os,'geteuid') and os.geteuid()==0 else []),'--no-pdf-header-footer','--disable-gpu','--disable-dev-shm-usage','--no-first-run','--user-data-dir='+str(Path(d)/'profile'),'--print-to-pdf='+str(p),h.as_uri()],timeout=60,check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
  return validate_pdf(p.read_bytes())
def credit(r):
 if r.get('headline'):return 'כותרת בלבד • '+r['source']+' • אין הרשאה מאומתת להעתקת הכתבה המלאה'
 return r['source']+' | '+r['author']+' | '+r['link']+' | CC BY: https://creativecommons.org/licenses/by/3.0/ | תרגום אוטומטי ככל שזמין; קטעים שלא תורגמו נשארים בשפת המקור. תמונות נכללות רק כאשר נמצא רישיון מתאים; '+('תוכן הערוץ' if r['full'] else 'תקציר בלבד')
import secrets, hmac, base64, sqlite3
from http.cookies import SimpleCookie
CLIENT=os.environ.get('GOOGLE_CLIENT_ID',''); SECRET=os.environ.get('GOOGLE_CLIENT_SECRET',''); BASE=os.environ.get('PUBLIC_URL','http://127.0.0.1:8782').rstrip('/')
KEY=os.environ.get('SESSION_SECRET','') or secrets.token_hex(32)
ADMINS={x.strip().lower() for x in os.environ.get('ADMIN_EMAILS','').split(',') if x.strip()}
AUTHDB=DATA_DIR/'editor.sqlite3'
SUPA=os.environ.get('SUPABASE_URL','').rstrip('/')
SUPA_KEY=os.environ.get('SUPABASE_SERVICE_ROLE_KEY','')
def remote(method, payload=None):
 headers={'apikey':SUPA_KEY,'Authorization':'Bearer '+SUPA_KEY,'Content-Type':'application/json'}
 with urlopen(Request(SUPA+'/rest/v1/editor_posts?select=data',data=json.dumps(payload).encode() if payload is not None else None,headers=headers,method=method),timeout=12) as f:
  raw=f.read();return json.loads(raw) if raw else []
def store_post(r):
 if SUPA and SUPA_KEY:remote('POST',{'id':r['id'],'data':r});return
 if BASE.startswith('https:'):raise RuntimeError('Persistent storage not configured')
 with db() as c:c.execute('INSERT INTO posts VALUES (?,?)',(r['id'],json.dumps(r,ensure_ascii=False)))
def db():
 c=sqlite3.connect(AUTHDB);c.execute('CREATE TABLE IF NOT EXISTS posts (id TEXT PRIMARY KEY, data TEXT NOT NULL)');return c
def posts():
 if SUPA and SUPA_KEY:return [x['data'] for x in remote('GET')]
 if BASE.startswith('https:'):return []
 with db() as c:return [json.loads(x[0]) for x in c.execute('SELECT data FROM posts')]
def signed(d):
 x=base64.urlsafe_b64encode(json.dumps(d).encode()).decode();return x+'.'+hmac.new(KEY.encode(),x.encode(),hashlib.sha256).hexdigest()
def decode(x):
 try:
  a,b=x.split('.');assert hmac.compare_digest(b,hmac.new(KEY.encode(),a.encode(),hashlib.sha256).hexdigest());d=json.loads(base64.urlsafe_b64decode(a));return d if d['exp']>time.time() else {}
 except Exception:return {}
class Handler(BaseHTTPRequestHandler):
 def cookie(self,name):
  try:return decode(SimpleCookie(self.headers.get('Cookie',''))[name].value)
  except Exception:return {}
 def session(self):return self.cookie('mabat_session')
 def isadmin(self):return self.session().get('user','').lower() in ADMINS
 def reply(self,code,body='',location=None,cookie=None,typ='text/plain'):
  b=body.encode();self.send_response(code);self.send_header('Content-Type',typ+'; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(b)))
  if location:self.send_header('Location',location)
  if cookie:self.send_header('Set-Cookie',cookie+'; Path=/; HttpOnly; SameSite=Lax'+('; Secure' if BASE.startswith('https:') else ''))
  self.end_headers();self.wfile.write(b)
 def do_POST(self):
  session=self.session()
  if not session or not hmac.compare_digest(session.get('csrf',''),self.headers.get('X-CSRF','')):return self.reply(403,'Forbidden')
  if self.path=='/logout':return self.reply(200,'OK',cookie='mabat_session=; Max-Age=0')
  if self.path!='/publish' or not session.get('user'):return self.reply(403,'Forbidden')
  try:
   n=int(self.headers.get('Content-Length','0'));assert 0<n<=100000
   d=json.loads(self.rfile.read(n));t=d['title'].strip();body=d['body'].strip();assert 0<len(t)<=300 and len(body)<=40000
   kind=d.get('kind','israel');assert kind in ('israel','breaking','tweets','world','politics','economy','religion','tech','cinema','series','music');assert d.get('rights') is True;assert re.search('[א-ת]',t);assert kind!='tweets' or self.isadmin()
   link='';permission=''
   if kind=='tweets':
    link=d.get('url','').strip();permission=d.get('permission','').strip();assert body and permission and len(permission)<=1000 and re.fullmatch(r'https://(?:www\.)?(?:x|twitter)\.com/[A-Za-z0-9_]+/status/[0-9]+',link)
   r=dict(id=secrets.token_hex(12),title=t,he=t,parts=[body] if body else [],cats=[kind],source='מערכת האתר',stamp=time.time(),full=bool(body) and kind!='tweets',headline=not body,images=False,link=link,editor=True,permission=permission)
   r['pending']=not self.isadmin();store_post(r)
   return self.reply(200,'OK')
  except Exception:return self.reply(400,'Invalid article')
 def auth(self,u):
  if u.path=='/session':
   d=self.session();return self.reply(200,json.dumps(dict(user=d.get('user'),csrf=d.get('csrf'),admin=self.isadmin())),typ='application/json')
  if not CLIENT or not SECRET or (BASE.startswith('https:') and not os.environ.get('SESSION_SECRET')):return self.reply(503,'Google OAuth is not configured')
  if u.path=='/login':
   state=secrets.token_urlsafe(32); verifier=secrets.token_urlsafe(48);challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=');q=urlencode(dict(client_id=CLIENT,redirect_uri=BASE+'/callback',response_type='code',scope='openid email',state=state,code_challenge=challenge,code_challenge_method='S256'))
   return self.reply(302,location='https://accounts.google.com/o/oauth2/v2/auth?'+q,cookie='mabat_state='+signed(dict(state=state,verifier=verifier,exp=time.time()+600)))
  try:
   q=parse_qs(u.query);st=self.cookie('mabat_state');assert st and hmac.compare_digest(st['state'],q['state'][0]);data=urlencode(dict(code=q['code'][0],client_id=CLIENT,client_secret=SECRET,redirect_uri=BASE+'/callback',grant_type='authorization_code',code_verifier=st['verifier'])).encode()
   with urlopen(Request('https://oauth2.googleapis.com/token',data=data),timeout=15) as f:token=json.load(f)['access_token']
   with urlopen(Request('https://openidconnect.googleapis.com/v1/userinfo',headers={'Authorization':'Bearer '+token}),timeout=15) as f:user=json.load(f)
   assert user.get('email_verified') is True and user.get('email')
   return self.reply(302,location='/',cookie='mabat_session='+signed(dict(user=user['email'],csrf=secrets.token_urlsafe(32),exp=time.time()+28800)))
  except Exception:return self.reply(400,'Google sign-in failed; please try again')

 def do_GET(self):
  u=urlsplit(self.path)
  if u.path in ('/session','/login','/callback'):return self.auth(u)
  typ='application/json';code=200
  try:
   if u.path=='/health':b=b'{"ok":true}'
   elif u.path in ('/favicon.svg','/favicon.ico'):b=FAVICON.encode();typ='image/svg+xml'
   elif u.path in ('/','/index.html'):b=PAGE.encode();typ='text/html'
   elif u.path=='/news':
    try: editorial=[r for r in posts() if not r.get('pending')]
    except Exception: editorial=[];STATUS['אחסון']='לא זמין'
    with LOCK:b=json.dumps({'rows':[{k:v for k,v in r.items() if k not in ('parts','translated','figures','permission','pending')} for r in sorted(list(DB.values())+editorial,key=lambda x:-x['stamp']) if re.search('[א-ת]',r.get('he') or r['title']) and (r.get('he') or not re.search('[A-Za-z]',r['title']))],'status':STATUS},ensure_ascii=False).encode()
   elif u.path=='/progress':b=json.dumps(PROGRESS.get(parse_qs(u.query).get('id',[''])[0],{}),ensure_ascii=False).encode()
   elif u.path=='/refresh':threading.Thread(target=refresh,daemon=True).start();b=b'{}'
   elif u.path in ('/article','/pdf'):
    rid=parse_qs(u.query)['id'][0];r=DB.get(rid) or next((x for x in posts() if x['id']==rid),None)
    if r is None or r.get('pending') or not r.get('full'):raise KeyError()
    if u.path=='/summary':return self.reply(200,json.dumps(quick_summary(r),ensure_ascii=False),typ='application/json')
    if r.get('editor') or r['source']=='מערכת האתר':return self.reply(200,json.dumps(dict(parts=r['parts'],title=r['title'],note='מערכת האתר'),ensure_ascii=False),typ='application/json')
    if u.path=='/pdf' and r.get('headline'):raise ValueError('PDF אינו זמין עבור כותרת בלבד')
    parts=article(r,strict=False)
    if u.path=='/pdf':
     if r.get('headline'):raise ValueError('PDF אינו זמין עבור כותרת בלבד')
     b=pdf(r,parts);typ='application/pdf'
    else:b=json.dumps({'parts':parts,'note':credit(r),'title':r.get('he') or r['title'],'images':[{'url':u,'credit':c} for u,c in image_candidates(r)]},ensure_ascii=False).encode()
   else:raise KeyError()
  except Exception as ex:code=404 if isinstance(ex,KeyError) else 503;typ='text/plain';b=str(ex).encode()
  self.send_response(code);self.send_header('Content-Type',typ+('' if typ=='application/pdf' else '; charset=utf-8'));self.send_header('Content-Length',str(len(b)));
  if typ=='application/pdf':self.send_header('Content-Disposition','attachment; filename=article.pdf')
  self.send_header('Cache-Control','no-store');self.end_headers();self.wfile.write(b)
if __name__=='__main__':
 port=int(os.environ.get('PORT','8782'))
 server=ThreadingHTTPServer((os.environ.get('HOST','127.0.0.1'),port),Handler)
 threading.Thread(target=loop,daemon=True).start()
 print(f'Listening on port {port}',flush=True)
 server.serve_forever()
