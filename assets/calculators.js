'use strict';
function calculate(tool,v){
 const money=n=>Number.isFinite(n)?new Intl.NumberFormat("ja-JP",{style:"currency",currency:"JPY",maximumFractionDigits:0}).format(n):"算出不可";
 const number=n=>Number.isFinite(n)?n.toLocaleString("ja-JP",{maximumFractionDigits:2}):"算出不可";
 const pct=n=>Number.isFinite(n)?number(n)+"%":"算出不可",times=n=>Number.isFinite(n)?number(n)+"倍":"算出不可",div=(a,b)=>b>0?a/b:NaN;
 const {p,q,d,t,r,y,a,b,n,f,s,c,m,o,e}=v,net=1-(t||0)/100;let stats=[],headers=[],rows=[];
 switch(tool){
 case "dividend":stats=[["配当利回り",pct(d/p*100)],["100株の年間配当",money(d*100)],["NISA年間受取",money(d*q)],["課税口座年間受取",money(d*q*net)],["年間受取差",money(d*q*(1-net))],["課税口座の手取利回り",pct(d/p*net*100)]];headers=["目標利回り","株価上限（円）","100株の購入額"];rows=[5,5.5,6,6.5,7].map(x=>{const cap=Math.floor(d/x*10000+1e-8)/100;return [pct(x),cap>0?number(cap):"—",cap>0?money(cap*100):"—"]});break;
 case "reinvest":{let u=p,w=p;headers=["年","NISA年末資産","課税年末資産","差額"];for(let i=1;i<=y;i++){u*=1+r/100;w*=1+r/100*net;rows.push([i+"年",money(u),money(w),money(u-w)])}const doubling=x=>x>0&&p>0?Math.ceil(Math.log(2)/Math.log1p(x)-1e-10)+"年":"到達なし";stats=[["NISA年末資産",money(u)],["課税年末資産",money(w)],["差額",money(u-w)],["NISA元本2倍",doubling(r/100)],["課税元本2倍",doubling(r/100*net)]];break;}
 case "average":{const total=p*q+a*n+f,avg=total/(q+n);stats=[["平均取得単価",number(avg)+"円"],["合計株数",number(q+n)+"株"],["取得総額",money(total)],["追加購入価格から損益分岐まで",a>0?pct((avg/a-1)*100):"算出不可"]];break;}
 case "benefit":{const capital=p*q,gross=d*q;stats=[["投資額",money(capital)],["配当利回り",pct(gross/capital*100)],["優待込み税引前利回り",pct((gross+b)/capital*100)],["配当税引後＋優待利回り",pct((gross*net+b)/capital*100)],["年間配当・優待の合計（税引前）",money(gross+b)]];break;}
 case "trade":{const capital=p*q+a,profit=s*q-b-capital,tax=Math.max(profit,0)*t/100;stats=[["取得総額",money(capital)],["税引前損益",money(profit)],["概算税額",money(tax)],["税引後損益",money(profit-tax)],["税引後損益率",pct(div(profit-tax,capital)*100)],["損益分岐売却単価",number((capital+b)/q)+"円"]];break;}
 case "cut":{const after=d*(1-c/100);stats=[["減配後の年間配当（1株）",number(after)+"円"],["減配前の取得時利回り",pct(d/p*100)],["減配後の取得時利回り",pct(after/p*100)],["減配前の手取配当",money(d*q*net)],["減配後の手取配当",money(after*q*net)],["年間手取減少額",money((d-after)*q*net)]];break;}
 case "fire":{const need=Math.max(m-o,0)*12,rate=r/100*net,target=need===0?0:div(need,rate);stats=[["配当で補う年間生活費",money(need)],["税引後想定利回り",pct(rate*100)],["必要元本",money(target)],["不足元本",money(Math.max(target-p,0))],["現資産の月間手取配当",money(p*rate/12)]];break;}
 case "valuation":stats=[["PER",times(div(p,e))],["PBR",times(div(p,b))],["簡易ROE",pct(div(e,b)*100)],["配当性向",pct(div(d,e)*100)],["配当利回り",pct(d/p*100)]];break;
 case "contribution":{const rate=Math.expm1(Math.log1p(r/100)/12);let balance=p;headers=["年","積立元本（初期資産含む）","評価額","運用損益"];for(let i=1;i<=y*12;i++){balance=balance*(1+rate)+m;if(i%12===0){const capital=p+i*m;rows.push([i/12+"年",money(capital),money(balance),money(balance-capital)])}}stats=[["最終評価額",money(balance)],["合計元本",money(p+m*y*12)],["運用損益",money(balance-p-m*y*12)]];break;}
 case "portfolio":{let capital=0,gross=0,received=0;headers=["銘柄","取得総額","年間配当","手取配当"];for(let i=0;i<5;i++){const cap=v["p"+i]*v["q"+i],g=v["d"+i]*v["q"+i],n=g*(v["a"+i]==="tax"?net:1);capital+=cap;gross+=g;received+=n;if(v["q"+i]>0)rows.push([i+1,money(cap),money(g),money(n)])}stats=[["合計取得額",money(capital)],["年間配当（税引前）",money(gross)],["年間手取配当",money(received)],["月平均手取配当",money(received/12)],["取得額ベース配当利回り",pct(div(gross,capital)*100)]];break;}
 default:throw Error("Unknown calculator");
 }return {stats,headers,rows};
}
if(typeof module!=='undefined')module.exports={calculate};
if(typeof document!=='undefined'){
 const form=document.getElementById('calc'),output=document.getElementById('results'),detail=document.getElementById('detail'),error=document.getElementById('error');
 const node=(tag,text)=>{const el=document.createElement(tag);if(text!==undefined)el.textContent=text;return el};
 function render(){output.replaceChildren();detail.replaceChildren();error.textContent='';const fields=[...form.querySelectorAll('input,select')];if(fields.some(e=>!e.validity.valid)){error.textContent='入力値の範囲を確認してください。';return;}const v=Object.fromEntries(fields.map(e=>[e.id,e.tagName==='SELECT'?e.value:e.valueAsNumber]));const {stats,headers,rows}=calculate(form.dataset.tool,v);for(const [label,value] of stats){const card=node('div');card.className='result';card.append(node('span',label),node('strong',value));output.append(card)}if(headers.length){const table=node('table'),thead=node('thead'),tr=node('tr');for(const h of headers){const th=node('th',h);th.scope='col';tr.append(th)}thead.append(tr);table.append(thead);const body=node('tbody');for(const row of rows){const tr=node('tr');row.forEach((val,i)=>{const td=node(i?'td':'th',val);if(!i)td.scope='row';tr.append(td)});body.append(tr)}table.append(body);detail.append(table)}}
 form.addEventListener('submit',e=>e.preventDefault());form.addEventListener('input',render);form.addEventListener('change',render);form.addEventListener('reset',()=>setTimeout(render,0));render();
}
