import "./style.css";
export const metadata = { title: "PulseScope Analytics", description: "Real-time product analytics" };
export default function Layout({children}:{children:React.ReactNode}) {
  return <html lang="en"><body><header><b>PulseScope</b><span>Realtime product analytics</span></header>{children}</body></html>;
}
