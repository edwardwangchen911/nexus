"use client";

import * as Dialog from "@radix-ui/react-dialog";
import { useRef, type ReactElement, type ReactNode } from "react";

import "./confirm-dialog.css";

type ConfirmDialogProps = {
  children: ReactElement;
  title: string;
  description: ReactNode;
  confirmLabel: string;
  danger?: boolean;
  onConfirm: () => void;
};

/** Bind the component key to the reviewed record. The caller owns pending/unknown state. */
export function ConfirmDialog({ children, title, description, confirmLabel, danger, onConfirm }: ConfirmDialogProps): ReactElement {
  const cancel = useRef<HTMLButtonElement>(null);
  return (
    <Dialog.Root>
      <Dialog.Trigger asChild>{children}</Dialog.Trigger>
      <Dialog.Portal>
        <Dialog.Overlay className="nexus-sheet-overlay" />
        <Dialog.Content
          className="dialog nexus-confirm-dialog"
          data-danger={danger}
          onOpenAutoFocus={(event) => {
            event.preventDefault();
            cancel.current?.focus();
          }}
        >
          <Dialog.Title>{title}</Dialog.Title>
          <Dialog.Description asChild><div>{description}</div></Dialog.Description>
          <div className="dialog__actions">
            <Dialog.Close className="button button--quiet" ref={cancel}>取消</Dialog.Close>
            <Dialog.Close className={danger ? "button button--danger" : "button button--primary"} onClick={onConfirm}>
              {confirmLabel}
            </Dialog.Close>
          </div>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
