import React,{useEffect,useRef,useState} from "react";
import {ActivityIndicator,AppState,Pressable,SafeAreaView,ScrollView,StyleSheet,Text,TextInput,View} from "react-native";
import NetInfo from "@react-native-community/netinfo";
import * as SecureStore from "expo-secure-store";
import {enroll,httpTransport,recordPunch,SyncWorker,view,type LocalStore} from "@offline/client-core";
import {InstallationSchema,type PunchType} from "@offline/shared";
import {openTabletStore} from "./src/expoSqliteStore";
const BASE=(process.env.EXPO_PUBLIC_API_URL??"http://10.0.2.2:3000").replace(/\/$/,"");
const TOKEN_KEY="punch-installation-token";
const nativeTransport=httpTransport(BASE);
let storePromise:Promise<LocalStore>|undefined;
const open=()=>storePromise??=(openTabletStore());
const format=(v:string|null)=>v?new Date(v).toLocaleString():"—";
export default function App(){
  const [data,setData]=useState<Awaited<ReturnType<typeof view>>>();
  const [employee,setEmployee]=useState("");
  const [location,setLocation]=useState("demo");
  const [secret,setSecret]=useState("");
  const [message,setMessage]=useState("");
  const [online,setOnline]=useState<boolean|null>(null);
  const [busy,setBusy]=useState(false);
  const store=useRef<LocalStore|null>(null);
  const worker=useRef<SyncWorker|null>(null);
  const writing=useRef(false);
  async function refresh(){if(store.current)setData(await view(store.current));}
  function sync(){if(data?.enrolled||store.current)void worker.current?.trigger().catch(e=>setMessage(String(e)));}
  useEffect(()=>{
    let disposed=false,ready=false;
    void open().then(async s=>{
      if(disposed)return;store.current=s;
      worker.current=new SyncWorker(s,{async sync(req,token){const secret=token==="securestore:v1"?await SecureStore.getItemAsync(TOKEN_KEY):token;if(!secret)return {status:401,body:{code:"LOCAL_CREDENTIAL_MISSING"}};return nativeTransport.sync(req,secret);}},100,undefined,()=>{if(!disposed)void refresh().catch(e=>setMessage(String(e)));});
      const initial=await view(s);if(disposed)return;setData(initial);ready=initial.enrolled;
      if(ready&&AppState.currentState==="active")sync();
    }).catch(e=>setMessage("Storage initialization failed: "+String(e)));
    const net=NetInfo.addEventListener(n=>{setOnline(n.isConnected);if(ready&&n.isConnected&&AppState.currentState==="active")sync();});
    const app=AppState.addEventListener("change",state=>{if(state==="active"&&ready)sync();});
    const timer=setInterval(()=>{if(AppState.currentState==="active"&&ready)sync();},60000);
    // Registration may happen after initialization; triggers check persisted enrollment.
    const check=setInterval(()=>{if(store.current&&!ready)void view(store.current).then(v=>{ready=v.enrolled;}).catch(()=>{});},2000);
    return()=>{disposed=true;net();app.remove();clearInterval(timer);clearInterval(check);};
  },[]);
  async function register(){
    if(!store.current||writing.current)return;
    writing.current=true;setBusy(true);
    try{
      const res=await fetch(BASE+"/v1/installations",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({locationId:location.trim(),deviceLabel:"Attendance tablet",enrollmentSecret:secret})});
      if(!res.ok)throw new Error("Enrollment rejected: "+res.status);
      const registered=InstallationSchema.parse(await res.json());
      await SecureStore.setItemAsync(TOKEN_KEY,registered.token);
      await enroll(store.current,{...registered,token:"securestore:v1"});setSecret("");setMessage("Tablet enrolled");await refresh();sync();
    }catch(e){setMessage(String(e));}finally{writing.current=false;setBusy(false);}
  }
  async function punch(type:PunchType){
    if(!store.current||writing.current)return;
    if(!employee.trim()){setMessage("Enter employee ID");return;}
    writing.current=true;setBusy(true);
    try{const e=await recordPunch(store.current,employee.trim(),type);setMessage("Recorded locally · "+e.type+" · #"+e.seq);setEmployee("");await refresh();sync();}
    catch(e){setMessage("Unable to record: "+String(e));}finally{writing.current=false;setBusy(false);}
  }
  return <SafeAreaView style={s.safe}><ScrollView contentContainerStyle={s.page} keyboardShouldPersistTaps="handled">
    <View style={s.header}><View><Text style={s.kicker}>OFFLINE PUNCH ENGINE</Text><Text style={s.title}>Attendance</Text></View><Text style={s.pill}>{online===null?"Unknown network":online?"Network available":"Offline"}</Text></View>
    {!data?<><ActivityIndicator/>{!!message&&<Text>{message}</Text>}</>:!data.enrolled?<View style={s.card}><Text style={s.h2}>Enroll this tablet</Text><Text style={s.muted}>One-time setup requires connectivity.</Text><TextInput style={s.input} value={location} onChangeText={setLocation} placeholder="Location ID"/><TextInput style={s.input} value={secret} onChangeText={setSecret} placeholder="Enrollment secret" secureTextEntry/><Pressable style={s.primary} disabled={busy} onPress={register}><Text style={s.white}>Enroll</Text></Pressable></View>:<>
      <View style={s.card}><Text style={s.h2}>Record a punch</Text><TextInput style={s.input} value={employee} onChangeText={setEmployee} placeholder="Employee ID" autoCapitalize="none" autoCorrect={false}/>
        <View style={s.row}><Pressable style={[s.primary,s.flex]} disabled={busy} onPress={()=>void punch("CLOCK_IN")}><Text style={s.white}>Clock in</Text></Pressable><Pressable style={[s.secondary,s.flex]} disabled={busy} onPress={()=>void punch("CLOCK_OUT")}><Text style={s.dark}>Clock out</Text></Pressable></View>
        {!!message&&<Text accessibilityLiveRegion="polite" style={s.muted}>{message}</Text>}
      </View>
      <View style={s.card}><View style={s.row}><View style={s.flex}><Text style={s.h2}>Synchronization</Text><Text style={s.muted}>{data.pending.length} pending · {data.state?.status??"OK"}</Text></View><Pressable style={s.secondary} onPress={sync}><Text style={s.dark}>Sync now</Text></Pressable></View><Text style={s.muted}>Last synced: {format(data.state?.last_success_at??null)}</Text>{!!data.state?.last_error&&<Text style={s.error}>{data.state.last_error} {data.state.blocked_code??""} {data.state.blocked_event_id??""}</Text>}</View>
      <View style={s.card}><Text style={s.h2}>Authoritative attendance</Text><Text style={s.muted}>Cached business date: {data.meta?.business_date??"Not synchronized"} · server-confirmed only</Text>
      {data.records.length===0?<Text style={s.muted}>No records in cached snapshot.</Text>:data.records.map(r=><View key={r.recordId} style={s.item}><View style={s.row}><Text style={s.h2}>Employee {r.employeeId}</Text><Text style={s.pill}>{r.status} · v{r.version}</Text></View><Text>{format(r.clockIn)} → {format(r.clockOut)}</Text>{r.flags.length>0&&<Text style={s.error}>{r.flags.join(", ")}</Text>}</View>)}</View>
      <View style={s.card}><Text style={s.h2}>Pending observations</Text><Text style={s.muted}>Stored on device; not yet installed in the server snapshot.</Text>{data.pending.length===0?<Text style={s.muted}>No pending punches.</Text>:data.pending.map(p=><View key={p.eventId} style={s.item}><Text style={s.dark}>#{p.seq} · Employee {p.employeeId} · {p.type}</Text><Text style={s.muted}>{format(p.wallTime)}</Text></View>)}</View>
    </>}
    <Text style={s.footer}>Independent engineering demo · synthetic data</Text>
  </ScrollView></SafeAreaView>;
}
const s=StyleSheet.create({safe:{flex:1,backgroundColor:"#f0f3f7"},page:{padding:24,gap:16,maxWidth:900,width:"100%",alignSelf:"center"},header:{flexDirection:"row",alignItems:"center",justifyContent:"space-between",gap:12},kicker:{fontSize:11,letterSpacing:2,color:"#52647b",fontWeight:"700"},title:{fontSize:34,fontWeight:"800",color:"#142238"},card:{backgroundColor:"white",borderRadius:14,padding:18,gap:12,borderWidth:1,borderColor:"#dbe2ea"},h2:{fontSize:17,fontWeight:"700",color:"#142238"},muted:{fontSize:13,color:"#52647b"},input:{borderColor:"#c9d3e0",borderWidth:1,borderRadius:8,padding:14,fontSize:19,color:"#142238"},row:{flexDirection:"row",alignItems:"center",justifyContent:"space-between",gap:10,flexWrap:"wrap"},flex:{flex:1},primary:{backgroundColor:"#173d68",padding:16,borderRadius:8,alignItems:"center"},secondary:{borderColor:"#173d68",borderWidth:1,padding:15,borderRadius:8,alignItems:"center"},white:{color:"white",fontWeight:"700",fontSize:16},dark:{color:"#173d68",fontWeight:"700"},pill:{backgroundColor:"#e5edf5",color:"#173d68",padding:8,borderRadius:6,fontSize:12},item:{borderTopWidth:1,borderColor:"#e2e8f0",paddingTop:12,gap:6},error:{color:"#9c3030",fontSize:13},footer:{textAlign:"center",color:"#52647b",fontSize:12}});
