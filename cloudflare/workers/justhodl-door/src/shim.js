// Served as /_door/shim.js and put first in the <head> of every page while the door is on.
//
// The pages call the data proxy, api.justhodl.ai, the bucket and a few engine addresses by their full names. Those are
// other sites to a browser, so the door's cookie is not sent to them. This sends every such call through /_door/ on
// justhodl.ai instead, where the cookie counts. No page had to be changed for it.
export const SHIM = `(function(){
"use strict";
if(window.__jhDoor)return;
var RULES=[
 [/^(?:https?|wss?):\\/\\/justhodl-data-proxy\\.raafouis\\.workers\\.dev(?=[\\/?#]|$)/i,"/_door/p"],
 [/^https?:\\/\\/(?:api\\.justhodl\\.ai|justhodl-ai-proxy\\.raafouis\\.workers\\.dev)(?=[\\/?#]|$)/i,"/_door/a"],
 [/^https?:\\/\\/justhodl-dashboard-live\\.s3(?:[.-]us-east-1)?\\.amazonaws\\.com(?=[\\/?#]|$)/i,"/_door/b"],
 [/^https?:\\/\\/s3(?:[.-]us-east-1)?\\.amazonaws\\.com\\/justhodl-dashboard-live(?=[\\/?#]|$)/i,"/_door/b"],
 [/^wss:\\/\\/q7vco36knh\\.execute-api\\.us-east-1\\.amazonaws\\.com\\/prod(?=[\\/?#]|$)/i,"/_door/w"],
 [/^https?:\\/\\/([a-z0-9]{20,64})\\.lambda-url\\.us-east-1\\.on\\.aws(?=[\\/?#]|$)/i,"/_door/f/$1"],
 [/^https?:\\/\\/www\\.justhodl\\.ai(?=[\\/?#]|$)/i,""]
];
var WS=/^wss?:/i,HERE=location.origin;
function to(u){
 var s=String(u==null?"":u);
 if(s.indexOf("//")===0)s="https:"+s;
 for(var i=0;i<RULES.length;i++){
  var m=RULES[i][0].exec(s);
  if(m){
   var rest=s.slice(m[0].length);
   if(rest.charAt(0)!=="/")rest="/"+rest;
   return (WS.test(s)?HERE.replace(/^http/,"ws"):HERE)+RULES[i][1].replace("$1",m[1]||"")+rest;
  }
 }
 return null;
}
function ours(u){try{return new URL(u,document.baseURI||location.href).origin===HERE}catch(e){return false}}
window.__jhDoor={to:to};
var F=window.fetch;
if(F)window.fetch=function(input,init){
 try{
  var isReq=typeof Request!=="undefined"&&input instanceof Request;
  var url=isReq?input.url:String(input),m=to(url);
  if(m||ours(url)){
   if(isReq){
    if(m||input.credentials==="omit"||(init&&init.credentials==="omit")){
     var keep={credentials:"same-origin"};
     if(m&&input.mode==="no-cors")keep.mode="same-origin";
     input=m?new Request(m,new Request(input,keep)):new Request(input,keep);
     if(init&&init.credentials)init=Object.assign({},init,{credentials:"same-origin"});
    }
   }else{
    if(m)input=m;
    if(init&&init.credentials==="omit")init=Object.assign({},init,{credentials:"same-origin"});
   }
  }
 }catch(e){}
 return F.call(this===undefined?window:this,input,init);
};
var X=window.XMLHttpRequest&&XMLHttpRequest.prototype.open;
if(X)XMLHttpRequest.prototype.open=function(){var a=Array.prototype.slice.call(arguments),m=to(a[1]);if(m)a[1]=m;return X.apply(this,a)};
["WebSocket","EventSource","Worker"].forEach(function(n){
 var C=window[n];if(!C)return;
 var P=function(u,o){return arguments.length>1?new C(to(u)||u,o):new C(to(u)||u)};
 P.prototype=C.prototype;
 ["CONNECTING","OPEN","CLOSING","CLOSED"].forEach(function(k){if(k in C)P[k]=C[k]});
 window[n]=P;
});
if(navigator.sendBeacon){var B=navigator.sendBeacon.bind(navigator);navigator.sendBeacon=function(u,d){return B(to(u)||u,d)}}
["click","auxclick"].forEach(function(t){document.addEventListener(t,function(e){
 var a=e.target&&e.target.closest&&e.target.closest("a[href]");
 if(a){var m=to(a.href);if(m)a.href=m}
},true)});
})();
`;
