"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.toStates = void 0;
const toStates = (t) => (Array.isArray(t) ? t : [t]).map((s) => (s === "wait" ? "waiting" : s)).filter((s) => ["waiting", "delayed", "active", "completed", "failed"].includes(s));
exports.toStates = toStates;
