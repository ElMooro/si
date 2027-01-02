// Served as /_two/shim.js and put first in the <head> of every page opened on the second address.
//
// The pages name the first address in full here and there, and the API and a few engines answer pages of the first address
// only. This sends those calls through the address the page is open on. Links go there too, so nobody is moved from one
// address to the other by a click. No page had to be changed for it.
export const SHIM = `(function(){
"use strict";
if(window.__jhSecond)return;
var HOME="https://justhodl.ai",HERE=location.origin;
var RULES=[
 [/^https?:\\/\\/(?:www\\.)?justhodl\\.ai(?=[\\/?#]|$)/i,""],
 [/^https?:\\/\\/api\\.justhodl\\.ai(?=[\\/?#]|$)/i,"/_two/a"],
 [/^https?:\\/\\/(__ENGINES__)\\.lambda-url\\.us-east-1\\.on\\.aws(?=[\\/?#]|$)/i,"/_two/e/$1"]
];
function to(u){
 var s=String(u==null?"":u);
 if(s.indexOf("//")===0)s="https:"+s;
 for(var i=0;i<RULES.length;i++){
  var m=RULES[i][0].exec(s);
  if(m){
   var rest=s.slice(m[0].length);
   if(rest.charAt(0)!=="/")rest="/"+rest;
   return HERE+RULES[i][1].replace("$1",m[1]||"")+rest;
  }
 }
 return null;
}
// The sign-in service sends people back to the first address only: a page there (address-return.html) hands them on to this one.
function back(u){
 try{var x=new URL(u||location.href,HERE);if(x.origin!==HERE)return u;return HOME+"/address-return.html?to="+encodeURIComponent(x.pathname+x.search)}catch(e){return u}
}
window.__jhSecond={to:to,back:back,home:HOME};
window.JUSTHODL_WSS_FORCE=true;
var F=window.fetch;
if(F)window.fetch=function(input,init){
 try{
  var isReq=typeof Request!=="undefined"&&input instanceof Request,m=to(isReq?input.url:input);
  if(m)input=isReq?new Request(m,new Request(input,input.mode==="no-cors"||input.mode==="navigate"?{mode:"same-origin"}:{})):m;
 }catch(e){}
 return F.call(this===undefined?window:this,input,init);
};
var X=window.XMLHttpRequest&&XMLHttpRequest.prototype.open;
if(X)XMLHttpRequest.prototype.open=function(){var a=Array.prototype.slice.call(arguments),m=to(a[1]);if(m)a[1]=m;return X.apply(this,a)};
["EventSource","Worker"].forEach(function(n){
 var C=window[n];if(!C)return;
 var P=function(u,o){return arguments.length>1?new C(to(u)||u,o):new C(to(u)||u)};
 P.prototype=C.prototype;
 ["CONNECTING","OPEN","CLOSED"].forEach(function(k){if(k in C)P[k]=C[k]});
 window[n]=P;
});
if(navigator.sendBeacon){var B=navigator.sendBeacon.bind(navigator);navigator.sendBeacon=function(u,d){return B(to(u)||u,d)}}
var O=window.open;
if(O)window.open=function(u){var a=Array.prototype.slice.call(arguments),m=u&&to(u);if(m)a[0]=m;return O.apply(window,a)};
["click","auxclick"].forEach(function(t){document.addEventListener(t,function(e){
 var a=e.target&&e.target.closest&&e.target.closest("a[href]");
 if(a){var m=to(a.href);if(m)a.href=m}
},true)});
})();
`;
