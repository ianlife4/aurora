/* XQ 自選股 .dsl 匯出 (掛牌雷達 index.html / esb.html 共用)
 *
 * 格式: OLE2/CFB, 內容流 FileContentSymbolList_0 = 「1,<GUID>;<組合名 Big5>,<項目>,<項目>…」
 *   商品項目 = 代碼+後綴 (興櫃 .TE / 上市櫃 .TW; .TWO 或裸代碼 XQ 會整批丟棄)
 *   次標題項目 = 「<文字 Big5>:」(名稱加半形冒號) — 2026-12-27 由 XQ 自己匯出的 .dsl 與
 *   雲端備份 SymbolList 的「富邦:」查證, XQ 會把它畫成整列的次標題。
 *   GUID = XQ 認組合的唯一依據 (2026-12-27 實測): 同 GUID 再匯入 → 直接取代; 不同 GUID → 就算同名也會另存成
 *   「興櫃雷達(1)」。所以每個組合的 GUID 要寫死, 不能每次匯出重新產生。
 */
(function(root){
"use strict";
var GROUP_ID={
  "興櫃雷達":"87E0682C-068B-4C86-A77C-A36C405FE24D",
  "掛牌":"AC421766-1A7E-4C8E-BB5F-AEC5E478029F"
};
var SEC=512, MINI=64, MINI_CUTOFF=4096;
var FREE=0xFFFFFFFF, EOC=0xFFFFFFFE, FATSECT=0xFFFFFFFD;

// 瀏覽器的 TextEncoder 不支援 Big5, 但 TextDecoder 支援 → 把標準 Big5 區 (A1–F9) 解一遍反查
var REV=null;
function big5(s){
  if(!REV){
    REV=new Map();
    var dec=new TextDecoder("big5"), two=new Uint8Array(2);
    for(var hi=0xA1;hi<=0xF9;hi++)for(var lo=0x40;lo<=0xFE;lo++){
      if(lo>0x7E&&lo<0xA1)continue;
      two[0]=hi;two[1]=lo;
      var ch=dec.decode(two);
      if(ch.length===1&&ch!=="\uFFFD"&&!REV.has(ch))REV.set(ch,[hi,lo]);
    }
  }
  var out=[];
  for(var i=0;i<s.length;i++){
    var c=s.charCodeAt(i), b=REV.get(s[i]);
    if(c<0x80)out.push(c);
    else if(b)out.push(b[0],b[1]);
    else out.push(0x3F);                     // Big5 沒有的字 → ?
  }
  return new Uint8Array(out);
}
function asciiBytes(s){var o=new Uint8Array(s.length);for(var i=0;i<s.length;i++)o[i]=s.charCodeAt(i)&0xFF;return o;}
function concatBytes(a){var t=0,i;for(i=0;i<a.length;i++)t+=a[i].length;var o=new Uint8Array(t),f=0;for(i=0;i<a.length;i++){o.set(a[i],f);f+=a[i].length;}return o;}
function writeDirEntry(view,bytes,off,name,etype,color,left,right,child,startSec,size){
  var nameLen=(name.length+1)*2;
  for(var i=0;i<name.length;i++){var c=name.charCodeAt(i);bytes[off+i*2]=c&0xFF;bytes[off+i*2+1]=(c>>8)&0xFF;}
  view.setUint16(off+64,nameLen,true);
  bytes[off+66]=etype;bytes[off+67]=color;
  view.setInt32(off+68,left,true);view.setInt32(off+72,right,true);view.setInt32(off+76,child,true);
  view.setUint32(off+116,startSec>>>0,true);view.setUint32(off+120,size>>>0,true);view.setUint32(off+124,0,true);
}
function buildXqDsl(group,items){
  var head=asciiBytes("1,"+GROUP_ID[group]+";");
  // items: 商品「代碼.後綴」或次標題 Big5 bytes, 依序以逗號接在組合名後面
  var parts=[head,big5(group)];
  items.forEach(function(it){parts.push(asciiBytes(","),typeof it==="string"?asciiBytes(it):it);});
  var fcsl=concatBytes(parts);
  var fcslLen=fcsl.length, fcslInMini=fcslLen<MINI_CUTOFF;
  var fcslMiniSecs=fcslInMini?Math.ceil(fcslLen/MINI):0;
  var miniSecs=2+fcslMiniSecs, miniStreamBytes=miniSecs*MINI;
  var miniStreamRegular=Math.ceil(miniStreamBytes/SEC);
  var fcslRegularSecs=fcslInMini?0:Math.ceil(fcslLen/SEC);
  var miniStreamFirstSec=3;
  var fcslFirstSec=fcslInMini?-1:miniStreamFirstSec+miniStreamRegular;
  var totalSecs=3+miniStreamRegular+fcslRegularSecs;
  var buf=new Uint8Array((1+totalSecs)*SEC), view=new DataView(buf.buffer);
  buf.set([0xD0,0xCF,0x11,0xE0,0xA1,0xB1,0x1A,0xE1],0);
  view.setUint16(24,0x003E,true);view.setUint16(26,0x0003,true);view.setUint16(28,0xFFFE,true);
  view.setUint16(30,9,true);view.setUint16(32,6,true);
  view.setUint32(40,0,true);view.setUint32(44,1,true);view.setUint32(48,1,true);
  view.setUint32(56,MINI_CUTOFF,true);view.setUint32(60,2,true);view.setUint32(64,1,true);
  view.setUint32(68,FREE,true);view.setUint32(76,0,true);
  for(var k=1;k<109;k++)view.setUint32(76+k*4,FREE,true);
  var fatOff=SEC;
  for(var i=0;i<128;i++)view.setUint32(fatOff+i*4,FREE,true);
  view.setUint32(fatOff+0,FATSECT,true);view.setUint32(fatOff+4,EOC,true);view.setUint32(fatOff+8,EOC,true);
  for(var i2=0;i2<miniStreamRegular;i2++){var cur=3+i2;view.setUint32(fatOff+cur*4,i2===miniStreamRegular-1?EOC:cur+1,true);}
  if(!fcslInMini)for(var i3=0;i3<fcslRegularSecs;i3++){var c2=fcslFirstSec+i3;view.setUint32(fatOff+c2*4,i3===fcslRegularSecs-1?EOC:c2+1,true);}
  var dirOff=SEC*2;
  writeDirEntry(view,buf,dirOff+0,"Root Entry",5,0,-1,-1,2,miniStreamFirstSec,miniSecs*MINI);
  writeDirEntry(view,buf,dirOff+128,"_SSHeader_",2,0,-1,-1,-1,0,36);
  writeDirEntry(view,buf,dirOff+256,"FileHeadFileCount",2,1,1,3,-1,1,4);
  writeDirEntry(view,buf,dirOff+384,"FileContentSymbolList_0",2,0,-1,-1,-1,fcslInMini?2:fcslFirstSec,fcslLen);
  var mfatOff=SEC*3;
  for(var m=0;m<128;m++)view.setUint32(mfatOff+m*4,FREE,true);
  view.setUint32(mfatOff+0,EOC,true);view.setUint32(mfatOff+4,EOC,true);
  if(fcslInMini)for(var n=0;n<fcslMiniSecs;n++){var mc=2+n;view.setUint32(mfatOff+mc*4,n===fcslMiniSecs-1?EOC:mc+1,true);}
  var mso=SEC*(1+miniStreamFirstSec);
  buf[mso+4]=0x54;buf[mso+5]=0x65;buf[mso+6]=0x73;buf[mso+7]=0x74;
  buf[mso+MINI]=1;
  if(fcslInMini)buf.set(fcsl,mso+2*MINI);
  if(!fcslInMini)buf.set(fcsl,SEC*(1+fcslFirstSec));
  return buf;
}

// 券商簡稱統一 (證交所/櫃買兩份名單寫法不同, 不統一會拆成兩個次標題)
var ALIAS={"中信":"中國信託","合作金庫":"合庫","群益":"群益金鼎","永豐":"永豐金"};
var UNKNOWN="主辦待確認";

/* rows → [{title, stocks:[{code,suffix}]}]: 依主辦券商分組, 家數多的在前, 沒有主辦的放最後。
 * 同一代號只留第一次出現的那筆。 */
function groupByLead(rows,leadOf,suffixOf){
  var seen=new Set(), g=new Map();
  rows.forEach(function(r){
    if(seen.has(r.code))return;
    seen.add(r.code);
    var t=String(leadOf(r)||"").replace(/[\s,;:]/g,"");
    t=t.normalize("NFKC");                 // 有的來源用相容字「⾦」, Big5 轉不出來會變 ?
    t=ALIAS[t]||t||UNKNOWN;
    if(!g.has(t))g.set(t,[]);
    g.get(t).push({code:r.code,suffix:suffixOf(r)});
  });
  return Array.from(g,function(e){return {title:e[0],stocks:e[1]};})
    .sort(function(a,b){return (a.title===UNKNOWN)-(b.title===UNKNOWN)||b.stocks.length-a.stocks.length;});
}
function build(group,sections){
  if(!GROUP_ID[group])throw new Error("xq_dsl.js 的 GROUP_ID 沒有「"+group+"」");
  var items=[];
  sections.forEach(function(s){
    items.push(concatBytes([big5(s.title),asciiBytes(":")]));
    s.stocks.forEach(function(x){items.push(x.code+x.suffix);});
  });
  return buildXqDsl(group,items);
}
function download(group,sections){
  var d=new Date(), p=function(n){return String(n).padStart(2,"0");};
  var blob=new Blob([build(group,sections)],{type:"application/octet-stream"});
  var url=URL.createObjectURL(blob), a=document.createElement("a");
  a.href=url;
  a.download="XQ自選股_"+group+"_"+d.getFullYear()+"-"+p(d.getMonth()+1)+"-"+p(d.getDate())+".dsl";
  document.body.appendChild(a);a.click();
  setTimeout(function(){a.remove();URL.revokeObjectURL(url);},0);
}
root.XqDsl={groupByLead:groupByLead,build:build,download:download};
})(typeof window!=="undefined"?window:globalThis);
