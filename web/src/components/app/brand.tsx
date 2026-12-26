import logo from "@/assets/doze-broker.svg";
import { cn } from "@/lib/utils";

/** The doze-broker mark: the sleeping bat on its yellow tile (doze-website/public/brand/doze-broker.svg). `swing`: the bat swings
 * on its perch when its link is hovered, as on doze-dev.com (no motion when the person asks for less). */
export function Logo({ size, swing = false, className }: { size: number; swing?: boolean; className?: string }) {
  return (
    <img
      src={logo}
      alt=""
      width={size}
      height={size}
      draggable={false}
      className={cn("shrink-0 select-none", swing && "transition-transform duration-[600ms] ease-[cubic-bezier(.2,.8,.2,1)] motion-safe:group-hover/brand:-rotate-12 motion-safe:group-hover/brand:scale-[1.06]", className)}
      style={{ width: size, height: size }}
    />
  );
}

/** The name as the brand writes it: "doze" in ink, "-broker" in the accent, in the family's display face (Bricolage Grotesque,
 * as on doze-dev.com). The visible text is the name itself ("doze-broker", once), so a heading made of it reads right. */
export function Wordmark({ className }: { className?: string }) {
  return (
    <span className={cn("font-display font-extrabold tracking-[-0.025em] whitespace-nowrap", className)}>
      <span className="text-bright">doze</span><span className="text-link">-broker</span>
    </span>
  );
}
