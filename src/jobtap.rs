use std::ffi::{CStr, CString, c_void};
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use flux_sys::core::{
    flux_incref, flux_job_result_t, flux_jobtap_dependency_add, flux_jobtap_dependency_remove,
    flux_jobtap_epilog_finish, flux_jobtap_epilog_start, flux_jobtap_error, flux_jobtap_get_flux,
    flux_jobtap_get_job_result, flux_jobtap_job_aux_get, flux_jobtap_job_aux_set,
    flux_jobtap_job_event_posted, flux_jobtap_job_lookup, flux_jobtap_job_set_flag,
    flux_jobtap_job_subscribe, flux_jobtap_job_unsubscribe, flux_jobtap_priority_unavail,
    flux_jobtap_prolog_finish, flux_jobtap_prolog_start, flux_jobtap_raise_exception,
    flux_jobtap_reject_job, flux_jobtap_reprioritize_all, flux_jobtap_reprioritize_job,
    flux_jobtap_service_register, flux_jobtap_service_register_ex, flux_plugin_aux_get,
    flux_plugin_aux_set, flux_plugin_t,
};
use indexmap::IndexMap;

use crate::callback_store::aux_get_or_create;
use crate::error::{FluxError, FluxReturnType, Result, flux_try};
use crate::flux_ptr_management::{
    AsFluxPtr, BorrowFluxPtr, Borrowed, FromFluxPtr, FromFluxPtrNoArgs, Owned, PossiblyDroppablePtr,
};
use crate::handle::{AuxThinPtrWrapper, FluxHandle};
use crate::job::{JobEventSeverity, JobId, JobResultCode};
use crate::msg::MessageRolemask;
use crate::msg_handler::{HandlerCallbackCell, MsgHandlerCallback, msg_handler_trampoline};
use crate::plugin::{Plugin, PluginArgs};

pub struct JobtapPlugin<State: PossiblyDroppablePtr<flux_plugin_t> = Owned<flux_plugin_t>> {
    plugin: Plugin<State>,
}

/// Aux storage key for the callbacks registered with [`JobtapPlugin::register_service`].
const SERVICES_AUX_KEY: &CStr = c"flux.rust.jobtap_services";

/// The Rust callbacks behind the services a jobtap plugin has registered, keyed by method.
///
/// Flux keeps a raw pointer to each callback for as long as the service is registered, which
/// is until the C plugin is destroyed. They therefore live in the C plugin's own aux storage
/// and not in the `JobtapPlugin` wrapper, which is routinely just a borrowed view that is
/// dropped long before the C plugin is.
///
/// Flux frees the service's message handler without ever invoking it, so it does not matter
/// whether this store or the handler is destroyed first when the plugin goes away.
#[derive(Default)]
struct JobtapServices {
    cells: IndexMap<String, Rc<HandlerCallbackCell>>,
}

pub type OwnedJobtapPlugin = JobtapPlugin<Owned<flux_plugin_t>>;
pub type BorrowedJobtapPlugin<'a> = JobtapPlugin<Borrowed<'a, flux_plugin_t>>;

impl OwnedJobtapPlugin {
    pub fn new() -> Result<Self> {
        Ok(Self {
            plugin: Plugin::new()?,
        })
    }
}

impl<State: PossiblyDroppablePtr<flux_plugin_t>> JobtapPlugin<State> {
    pub fn get_flux(&self) -> Result<FluxHandle> {
        // Get the raw flux_t pointer for the plugin
        let flux_ptr = flux_try!(flux_jobtap_get_flux(self.plugin.as_mut_ptr()))?;
        // Increment the reference count of flux_ptr so that FluxHandle::drop cannot fully free
        // the unowned flux_t pointer
        let flux_ptr_for_rust = unsafe { flux_incref(flux_ptr) };
        // Wrap the flux_t pointer in FluxHandle and return
        unsafe { FluxHandle::from_ptr(flux_ptr_for_rust) }
    }

    /// Register `callback` to handle requests to `job-manager.<plugin name>.<method>`.
    ///
    /// The callback is owned by the plugin and lives until the C plugin is destroyed, so this
    /// is safe to call on a borrowed plugin such as the one given to `flux_plugin_init`.
    /// Registering the same method twice is an error because Flux still refers to the first
    /// callback.
    pub fn register_service(
        &mut self,
        method: &str,
        callback: MsgHandlerCallback,
        rolemask: Option<MessageRolemask>,
    ) -> Result<()> {
        let c_method = CString::new(method)?;
        // Reserve the callback cell in plugin-owned storage before publishing its raw pointer
        // to Flux. Keep only the stable store pointer across the FFI call, not a Rust borrow.
        let services = self.services_mut()? as *mut JobtapServices;
        if unsafe { (*services).cells.contains_key(method) } {
            return Err(FluxError::Logic(format!(
                "A jobtap service is already registered for method '{method}'"
            )));
        }
        let cell = HandlerCallbackCell::new(callback);
        let arg_ptr = cell.as_arg();
        unsafe {
            (*services).cells.insert(method.to_string(), cell);
        }

        let registration = if let Some(rmask) = rolemask {
            flux_try!(flux_jobtap_service_register_ex(
                self.plugin.as_mut_ptr(),
                c_method.as_ptr(),
                rmask.bits(),
                Some(msg_handler_trampoline),
                arg_ptr,
            ))
        } else {
            flux_try!(flux_jobtap_service_register(
                self.plugin.as_mut_ptr(),
                c_method.as_ptr(),
                Some(msg_handler_trampoline),
                arg_ptr,
            ))
        };
        if let Err(err) = registration {
            // Flux's registration contract leaves no handler installed on failure. Remove
            // the reserved cell so a later retry can use the same method.
            let removed = unsafe { (*services).cells.shift_remove(method) };
            drop(removed);
            return Err(err);
        }
        Ok(())
    }

    /// The services registered on this plugin, creating the store on first use.
    fn services_mut(&mut self) -> Result<&mut JobtapServices> {
        // SAFETY: the pointer is a live plugin, the key is only ever used with this type,
        // and `&mut self` rules out concurrent access through this wrapper. The borrow is not
        // held across a call into Flux.
        let ptr = unsafe {
            aux_get_or_create::<flux_plugin_t, JobtapServices>(
                self.plugin.as_mut_ptr(),
                SERVICES_AUX_KEY,
                flux_plugin_aux_get,
                flux_plugin_aux_set,
            )?
        };
        Ok(unsafe { &mut *ptr })
    }

    pub fn reprioritize_all(&self) -> Result<()> {
        flux_try!(empty_ok flux_jobtap_reprioritize_all(self.plugin.as_mut_ptr()))
    }

    pub fn reprioritize_job(&self, jobid: JobId, priority: u32) -> Result<()> {
        flux_try!(empty_ok flux_jobtap_reprioritize_job(self.plugin.as_mut_ptr(), jobid.0, priority))
    }

    pub fn mark_priority_unavail(&self, args: &PluginArgs) -> Result<()> {
        flux_try!(empty_ok flux_jobtap_priority_unavail(self.plugin.as_mut_ptr(), args.as_mut_ptr()))
    }

    pub fn return_error(&self, args: &PluginArgs, msg: &str) -> Result<()> {
        let c_msg = CString::new(msg)?;
        flux_try!(empty_ok
            flux_jobtap_error(
                self.plugin.as_mut_ptr(),
                args.as_mut_ptr(),
                c"%s".as_ptr(),
                c_msg.as_ptr(),
            )
        )
    }

    pub fn reject_job(&self, args: &PluginArgs, msg: Option<&str>) -> Result<()> {
        let fmt_opt = msg.map(|m| (c"%s", CString::new(m)));
        if let Some((fmt, c_msg_res)) = fmt_opt {
            let c_msg = c_msg_res?;
            flux_try!(empty_ok
                flux_jobtap_reject_job(
                    self.plugin.as_mut_ptr(),
                    args.as_mut_ptr(),
                    fmt.as_ptr(),
                    c_msg.as_ptr(),
                )
            )
        } else {
            flux_try!(empty_ok
                flux_jobtap_reject_job(
                    self.plugin.as_mut_ptr(),
                    args.as_mut_ptr(),
                    std::ptr::null(),
                )
            )
        }
    }

    pub fn add_dependency(&self, id: JobId, description: &str) -> Result<()> {
        // Convert the description to a C string
        let c_desc = CString::new(description)?;
        // Add the dependency with the C API
        let rc =
            unsafe { flux_jobtap_dependency_add(self.plugin.as_mut_ptr(), id.0, c_desc.as_ptr()) };
        // Some errno values have special meanings for this function.
        // Check for those errno values, and return descriptive errors, if needed
        if rc == -1 {
            let last_os_error = std::io::Error::last_os_error();
            let errno_val = last_os_error.raw_os_error();
            if let Some(inner_errno_val) = errno_val {
                if inner_errno_val == libc::ENOENT {
                    return Err(FluxError::Logic("Provided job ID not found".to_string()));
                } else if inner_errno_val == libc::EEXIST {
                    return Err(FluxError::Logic(
                        "A dependency with the provided description has already been used"
                            .to_string(),
                    ));
                }
            }
        }
        FluxReturnType::check_flux_return(rc, "flux_jobtap_dependency_add").map(|_| ())
    }

    pub fn remove_dependency(&self, id: JobId, description: &str) -> Result<()> {
        // Convert the description to a C string
        let c_desc = CString::new(description)?;
        // Remove the dependency with the C API
        let rc = unsafe {
            flux_jobtap_dependency_remove(self.plugin.as_mut_ptr(), id.0, c_desc.as_ptr())
        };
        // Some errno values have special meanings for this function.
        // Check for those errno values, and return descriptive errors, if needed
        if rc == -1 {
            let last_os_error = std::io::Error::last_os_error();
            let errno_val = last_os_error.raw_os_error();
            if let Some(inner_errno_val) = errno_val
                && inner_errno_val == libc::ENOENT
            {
                return Err(FluxError::Logic("Provided job ID not found".to_string()));
            }
        }
        FluxReturnType::check_flux_return(rc, "flux_jobtap_dependency_remove").map(|_| ())
    }

    pub fn set_job_aux<T: Send + Sync + 'static>(
        &self,
        id: JobId,
        name: &str,
        val: T,
    ) -> Result<()> {
        let c_name = CString::new(name)?;
        let wrapper = Box::new(AuxThinPtrWrapper {
            inner: Box::new(val),
        });
        let raw_data_ptr = Box::into_raw(wrapper) as *mut c_void;

        extern "C" fn destroy_aux_trampoline(ptr: *mut c_void) {
            if !ptr.is_null() {
                unsafe {
                    let _ = Box::from_raw(ptr as *mut AuxThinPtrWrapper);
                }
            }
        }

        let rc = unsafe {
            flux_jobtap_job_aux_set(
                self.plugin.as_mut_ptr(),
                id.0,
                c_name.as_ptr(),
                raw_data_ptr,
                Some(destroy_aux_trampoline),
            )
        };
        if rc == -1 {
            // Capture errno before dropping user data, whose Drop impl may clobber errno
            let err = std::io::Error::last_os_error();
            let _ = unsafe { Box::from_raw(raw_data_ptr as *mut AuxThinPtrWrapper) };
            Err(FluxError::System("flux_jobtap_job_aux_set", err))
        } else {
            Ok(())
        }
    }

    pub fn get_job_aux<T: 'static>(&self, id: JobId, key: &str) -> Result<&T> {
        let raw_ptr = self.get_job_aux_raw(id, key)?;
        let wrapper = unsafe { &*(raw_ptr as *const AuxThinPtrWrapper) };
        match wrapper.inner.downcast_ref::<T>() {
            Some(typed_ref) => Ok(typed_ref),
            None => Err(FluxError::Logic(format!(
                "Type mismatch for aux key '{key}' and job '{}'",
                id.f58().ok().unwrap_or_else(|| id.0.to_string())
            ))),
        }
    }

    pub fn get_job_aux_raw(&self, id: JobId, key: &str) -> Result<*mut c_void> {
        let c_key = CString::new(key)?;
        flux_try!(flux_jobtap_job_aux_get(
            self.plugin.as_mut_ptr(),
            id.0,
            c_key.as_ptr()
        ))
    }

    pub fn delete_job_aux(&self, id: JobId, name: &str) -> Result<()> {
        let c_name = CString::new(name)?;
        flux_try!(empty_ok
            flux_jobtap_job_aux_set(
                self.plugin.as_mut_ptr(),
                id.0,
                c_name.as_ptr(),
                std::ptr::null_mut(),
                None,
            )
        )
    }

    pub fn set_job_flag(&self, id: JobId, flag: &str) -> Result<()> {
        let c_flag = CString::new(flag)?;
        flux_try!(empty_ok flux_jobtap_job_set_flag(self.plugin.as_mut_ptr(), id.0, c_flag.as_ptr()))
    }

    pub fn raise_job_execption(
        &self,
        id: JobId,
        exception_type: &str,
        severity: JobEventSeverity,
        message: Option<&str>,
    ) -> Result<()> {
        let c_type = CString::new(exception_type)?;
        let msg_tup = message.map(|m| (c"%s", CString::new(m)));
        if let Some((fmt, c_msg_res)) = msg_tup {
            let c_msg = c_msg_res?;
            flux_try!(empty_ok
                flux_jobtap_raise_exception(
                    self.plugin.as_mut_ptr(),
                    id.0,
                    c_type.as_ptr(),
                    *severity as _,
                    fmt.as_ptr(),
                    c_msg.as_ptr(),
                )
            )
        } else {
            flux_try!(empty_ok
                flux_jobtap_raise_exception(
                    self.plugin.as_mut_ptr(),
                    id.0,
                    c_type.as_ptr(),
                    *severity as _,
                    std::ptr::null(),
                )
            )
        }
    }

    // TODO implement these once one of the following changes are made:
    //   1. Update the minimum required Rust version to ... (released early 2026)
    //   2. Update Flux-Core itself to have versions of these functions that don't require Jansson format strings
    //   3. Make our own bindings around Jansson
    //
    // pub fn post_job_event<S: Serialize>(
    //     &self,
    //     id: JobId,
    //     name: &str,
    //     context: Option<S>,
    // ) -> Result<()> {
    //     let c_name = CString::new(name)?;
    //     let rc = if let Some(ctx) = context {
    //         let json_val = serde_json::to_value(ctx)?;
    //     } else {
    //         unsafe {
    //             flux_jobtap_event_post_pack(
    //                 self.plugin.as_mut_ptr,
    //                 id.0,
    //                 c_name.as_ptr(),
    //                 std::ptr::null(),
    //             )
    //         }
    //     };
    // }

    // pub fn update_jobspec(&self, updates: Map<String, Value>) -> Result<()> {
    //     unimplemented!()
    // }

    // pub fn update_jobspec_for_id(&self, id: JobId, updates: Map<String, Value>) -> Result<()> {
    //     unimplemented!()
    // }

    pub fn lookup_job(&self, id: JobId) -> Result<PluginArgs> {
        let plugin_arg_ptr = unsafe { flux_jobtap_job_lookup(self.plugin.as_mut_ptr(), id.0) };
        if plugin_arg_ptr.is_null() {
            let last_os_error = std::io::Error::last_os_error();
            let errno_val = last_os_error.raw_os_error();
            if let Some(inner_errno_val) = errno_val
                && inner_errno_val == libc::ENOENT
            {
                return Err(FluxError::Logic("Provided job ID not found".to_string()));
            }
        }
        FluxReturnType::check_flux_return(plugin_arg_ptr, "flux_jobtap_job_lookup")?;
        unsafe { PluginArgs::from_ptr(plugin_arg_ptr) }
    }

    pub fn get_job_result(&self, id: JobId) -> Result<JobResultCode> {
        let mut job_result: flux_job_result_t = JobResultCode::NONE.bits();
        flux_try!(flux_jobtap_get_job_result(
            self.plugin.as_mut_ptr(),
            id.0,
            &mut job_result as *mut flux_job_result_t,
        ))?;
        Ok(JobResultCode::from(job_result))
    }

    pub fn check_for_posted_event(&self, id: JobId, event_name: &str) -> Result<bool> {
        let c_event_name = CString::new(event_name)?;
        let rc = flux_try!(flux_jobtap_job_event_posted(
            self.plugin.as_mut_ptr(),
            id.0,
            c_event_name.as_ptr()
        ))?;
        Ok(rc == 1)
    }

    pub fn subscribe_to_job_events(&mut self, id: JobId) -> Result<()> {
        flux_try!(empty_ok flux_jobtap_job_subscribe(self.plugin.as_mut_ptr(), id.0))
    }

    pub fn unsubscribe_from_job_events(&mut self, id: JobId) {
        unsafe {
            flux_jobtap_job_unsubscribe(self.plugin.as_mut_ptr(), id.0);
        }
    }

    pub fn start_prolog(&self, description: &str) -> Result<()> {
        let c_desc = CString::new(description)?;
        flux_try!(empty_ok flux_jobtap_prolog_start(self.plugin.as_mut_ptr(), c_desc.as_ptr()))
    }

    pub fn finish_prolog(&self, id: JobId, description: &str, status: i32) -> Result<()> {
        let c_desc = CString::new(description)?;
        flux_try!(empty_ok
            flux_jobtap_prolog_finish(self.plugin.as_mut_ptr(), id.0, c_desc.as_ptr(), status)
        )
    }

    pub fn start_epilog(&self, description: &str) -> Result<()> {
        let c_desc = CString::new(description)?;
        flux_try!(empty_ok flux_jobtap_epilog_start(self.plugin.as_mut_ptr(), c_desc.as_ptr()))
    }

    pub fn finish_epilog(&self, id: JobId, description: &str, status: i32) -> Result<()> {
        let c_desc = CString::new(description)?;
        flux_try!(empty_ok
            flux_jobtap_epilog_finish(self.plugin.as_mut_ptr(), id.0, c_desc.as_ptr(), status)
        )
    }

    // TODO consider whether to add a wrapper to flux_jobtap_call
}

impl<State: PossiblyDroppablePtr<flux_plugin_t>> Deref for JobtapPlugin<State> {
    type Target = Plugin<State>;

    fn deref(&self) -> &Self::Target {
        &self.plugin
    }
}

impl<State: PossiblyDroppablePtr<flux_plugin_t>> DerefMut for JobtapPlugin<State> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.plugin
    }
}

unsafe impl<'a> BorrowFluxPtr for BorrowedJobtapPlugin<'a> {
    type CType = flux_plugin_t;
    type FromRawArgs = ();

    unsafe fn borrow_raw(ptr: *mut Self::CType, args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            plugin: unsafe { Plugin::borrow_raw(ptr, args)? },
        })
    }
}

unsafe impl FromFluxPtr for OwnedJobtapPlugin {
    type CType = flux_plugin_t;
    type FromRawArgs = ();

    unsafe fn from_raw(ptr: *mut Self::CType, args: Self::FromRawArgs) -> Result<Self> {
        Ok(Self {
            plugin: unsafe { Plugin::from_raw(ptr, args)? },
        })
    }
}

pub type JobtapPluginEntrypoint = fn(BorrowedJobtapPlugin<'_>) -> Result<()>;

#[macro_export]
macro_rules! __create_jobtap_entrypoint_macro {
    ($user_jobtap_init:path) => {
        const _: $crate::jobtap::JobtapPluginEntrypoint = $user_jobtap_init;

        #[unsafe(no_mangle)]
        pub extern "C" fn flux_plugin_init(
            p: *mut ::flux_sys::core::flux_plugin_t,
        ) -> ::std::ffi::c_int {
            let flux_plugin = match unsafe {
                <$crate::jobtap::JobtapPlugin as $crate::BorrowFluxPtrNoArgs>::borrow_ptr(p)
            } {
                Ok(jp) => jp,
                Err(e) => return $crate::error::to_flux_rc(Err(e), None),
            };
            let flux_handle = flux_plugin.get_flux().ok();
            $crate::error::to_flux_rc($user_jobtap_init(flux_plugin), flux_handle.as_ref())
        }
    };
}

pub use crate::__create_jobtap_entrypoint_macro as create_jobtap_entrypoint;
