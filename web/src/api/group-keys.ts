// Which cached answers are one group's own.

/** Whether a query key is one group's own: its pages, its forms and its requests on Live. Asked again after the group
 * is deleted, while its page still shows, each would answer 404. */
export function isOfGroup(key: readonly unknown[], id: string): boolean {
  return (key[0] === "group" || key[0] === "live-group-wire") && key[1] === id;
}
