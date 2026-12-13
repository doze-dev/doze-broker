// The head of a section of a long page.

/** The head of a section of a long page: its name and a static sentence. */
export function SectionHead({ id, title, sub, actions }: { id: string; title: string; sub?: React.ReactNode; actions?: React.ReactNode }) {
  return (
    <div className="mb-4 flex flex-wrap items-end justify-between gap-x-6 gap-y-3">
      <div className="min-w-0 flex-1 basis-[26rem]">
        <h2 id={id} className="scroll-mt-20 text-[20px] font-medium tracking-[-0.01em] text-bright">
          {title}
        </h2>
        {sub && <p className="mt-1 max-w-[52rem] text-[13.5px] leading-[21px] text-muted-foreground">{sub}</p>}
      </div>
      {actions && <div className="flex flex-none flex-wrap items-center gap-2">{actions}</div>}
    </div>
  );
}
