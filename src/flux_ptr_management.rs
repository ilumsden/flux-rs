#![allow(clippy::missing_safety_doc)]

use std::{marker::PhantomData, ops::Deref, ptr::NonNull};

use crate::error::{FluxError, Result};

/// A trait defining the interface for Rust objects to be built from raw Flux C pointers
/// without assuming ownership.
///
/// # Safety
///
/// Implementations must respect the documented non-owning drop behavior and the pointer and
/// lifetime requirements of the Flux object they wrap. In particular, exposing a safe method on
/// the wrapper must not require the caller to uphold additional undocumented pointer invariants.
pub unsafe trait BorrowFluxPtr: Sized {
    /// The C pointer type, which should almost always come from flux-sys
    type CType;
    /// The type of additional arguments accepted
    type FromRawArgs;

    /// Constructs the Rust type from a Flux C pointer without assuming ownership over the pointer.
    ///
    /// When a Rust object is created with this method, its implementation of `Drop` is expected
    /// to **not** free the underlying C pointer.
    ///
    /// # Safety
    ///
    /// A non-null `ptr` must identify a live, initialized object of the expected C type and
    /// remain valid for all uses of the returned wrapper and any references derived from it,
    /// including cleanup that touches the object. The lifetime is not inferred from the raw
    /// pointer: it must be chosen so that no safe use can outlive the object.
    /// The caller must also uphold the wrapped type's aliasing and thread-safety requirements:
    /// in particular, prevent invalidation of live Rust references and conflicting access through
    /// other Rust or C aliases, including if a `Send` wrapper is moved to another thread. These
    /// requirements do not preclude aliases or sequential handoffs when the concrete API permits
    /// them. Any additional implementation-specific
    /// requirements on `ptr` or `args` also apply. A null pointer is handled according to the
    /// implementation's documented behavior; it must not be dereferenced.
    unsafe fn borrow_raw(ptr: *mut Self::CType, args: Self::FromRawArgs) -> Result<Self>;
}

/// A trait defining the interface for Rust objects to be built from raw Flux C pointers
/// while assuming ownership.
///
/// # Safety
///
/// Implementations must adopt and release the reference or allocation according to the wrapped
/// C type's ownership rules and make their pointer and failure-path requirements clear.
pub unsafe trait FromFluxPtr: Sized {
    /// The C pointer type, which should almost always come from flux-sys
    type CType;
    /// The type of additional arguments accepted
    type FromRawArgs;

    /// Constructs the Rust type from a Flux C pointer and assumes ownership over the pointer.
    ///
    /// When a Rust object is created with this method, its implementation of `Drop` is expected
    /// to release the adopted C allocation or reference using the appropriate destructor.
    ///
    /// # Safety
    ///
    /// A non-null `ptr` must identify a live, initialized C object of the expected type. The
    /// caller must transfer one valid allocation or owned reference that may be released by the
    /// wrapper's destructor, and must not also release that same ownership. Any remaining
    /// aliases must respect the C type's lifetime, aliasing, and thread-safety rules, including
    /// after a `Send` wrapper is moved to another thread. The caller must satisfy additional
    /// implementation-specific requirements on `ptr` and `args` and check the implementation's
    /// ownership behavior if construction fails. Null handling is implementation-specific.
    unsafe fn from_raw(ptr: *mut Self::CType, args: Self::FromRawArgs) -> Result<Self>;
}

/// A trait defining convenience wrappers over BorrowFluxPtr when FromRawArgs is `()`
///
/// Automatically implemented for each `BorrowFluxPtr<FromRawArgs = ()>` type.
///
/// # Safety
///
/// Implementations must uphold the same requirements as [`BorrowFluxPtr`].
pub unsafe trait BorrowFluxPtrNoArgs: BorrowFluxPtr<FromRawArgs = ()> {
    /// Borrow a C object with no additional arguments.
    ///
    /// # Safety
    ///
    /// The requirements of [`BorrowFluxPtr::borrow_raw`] apply.
    unsafe fn borrow_ptr(ptr: *mut Self::CType) -> Result<Self> {
        unsafe { Self::borrow_raw(ptr, ()) }
    }
}

/// A trait defining convenience wrappers over FromFluxPtr when FromRawArgs is `()`
///
/// So long as this trait is brought into scope (i.e., with `use flux_core::FromFluxPtrNoArgs;`),
/// it will be auto-implemented for any type that implements FromFluxPtr with `FromRawArgs = ()`.
///
/// # Safety
///
/// Implementations must uphold the same requirements as [`FromFluxPtr`].
pub unsafe trait FromFluxPtrNoArgs: FromFluxPtr<FromRawArgs = ()> {
    /// Adopt a C object with no additional arguments.
    ///
    /// # Safety
    ///
    /// The requirements of [`FromFluxPtr::from_raw`] apply.
    unsafe fn from_ptr(ptr: *mut Self::CType) -> Result<Self> {
        unsafe { Self::from_raw(ptr, ()) }
    }
}

unsafe impl<T: BorrowFluxPtr<FromRawArgs = ()>> BorrowFluxPtrNoArgs for T {}
unsafe impl<T: FromFluxPtr<FromRawArgs = ()>> FromFluxPtrNoArgs for T {}

/// A trait defining the interface for obtaining raw Flux C pointers from Rust objects
/// without assuming ownership.
///
/// # Safety
///
/// Implementations must return a pointer corresponding to the wrapped object without
/// transferring its ownership. The returned pointer may only be used in accordance with the
/// wrapped object's lifetime and the underlying C API's aliasing and threading requirements.
pub unsafe trait AsFluxPtr: Sized {
    type CType;

    /// Returns a non-owning raw pointer to the underlying Flux C object.
    ///
    /// A mutable raw pointer does not itself grant permission to mutate the object or extend
    /// its lifetime. Code using it must uphold the concrete wrapper's and C API's safety rules.
    fn as_mut_ptr(&self) -> *mut Self::CType;
}

/// A trait defining the interface for obtaining raw Flux C pointers from Rust objects
/// while assuming ownership.
///
/// # Safety
///
/// Implementations must transfer an owned allocation or reference to the recipient without
/// releasing that same ownership when the wrapper is consumed. They must preserve any
/// dependencies needed to use and eventually release the transferred C object.
pub unsafe trait IntoFluxPtr: AsFluxPtr {
    /// Consumes the Rust object and transfers ownership of the C pointer to the caller.
    fn into_raw(self) -> *mut Self::CType;
}

macro_rules! define_as_flux_ptr_body {
    ($c_type:ty, $flux_ptr_field:ident) => {
        type CType = $c_type;

        fn as_mut_ptr(&self) -> *mut Self::CType {
            self.$flux_ptr_field.as_mut_ptr()
        }
    };
}

macro_rules! define_into_flux_ptr_body {
    ($flux_ptr_field:ident) => {
        fn into_raw(self) -> *mut Self::CType {
            self.$flux_ptr_field.into_raw()
        }
    };
}

pub(crate) use define_as_flux_ptr_body;
pub(crate) use define_into_flux_ptr_body;

pub trait PossiblyDroppablePtr<T> {
    const IS_OWNED: bool;

    fn drop_ptr(&mut self, ptr: NonNull<T>);
}

/// The type of the destructor for a Flux C pointer of type `T`.
pub type FluxPtrDestructor<T> = unsafe extern "C" fn(*mut T);

pub struct Owned<T> {
    /// The destructor for the pointer.
    pub(crate) destructor: FluxPtrDestructor<T>,
}

impl<T> PossiblyDroppablePtr<T> for Owned<T> {
    const IS_OWNED: bool = true;

    fn drop_ptr(&mut self, ptr: NonNull<T>) {
        unsafe {
            (self.destructor)(ptr.as_ptr());
        }
    }
}

impl<T> Deref for Owned<T> {
    type Target = FluxPtrDestructor<T>;

    fn deref(&self) -> &Self::Target {
        &self.destructor
    }
}

pub struct Borrowed<'a, T> {
    /// Binds this struct to the lifetime 'a
    _marker: PhantomData<&'a mut T>,
}

impl<'a, T> PossiblyDroppablePtr<T> for Borrowed<'a, T> {
    const IS_OWNED: bool = false;

    fn drop_ptr(&mut self, _ptr: NonNull<T>) {
        // Nothing to do for a borrowed value
    }
}

/// A struct for managing Flux C pointers that are either owned or borrowed by Rust.
pub struct FluxPtr<T, State: PossiblyDroppablePtr<T>> {
    /// The actual Flux C pointer.
    pub(crate) inner: NonNull<T>,
    /// The member indicating whether the pointer is owned or borrowed
    pub(crate) state: State,
}

impl<T, State> Drop for FluxPtr<T, State>
where
    State: PossiblyDroppablePtr<T>,
{
    /// Free the underlying C pointer using the destructor only if the pointer is owned.
    fn drop(&mut self) {
        self.state.drop_ptr(self.inner);
    }
}

impl<T> FluxPtr<T, Owned<T>> {
    /// Create a FluxPtr object that owns the underlying Flux C pointer.
    pub fn create_owned(ptr: *mut T, destructor: FluxPtrDestructor<T>) -> Result<Self> {
        let non_null_ptr = NonNull::new(ptr).ok_or_else(|| {
            FluxError::Logic("Cannot create a FluxPtr object from a NULL C pointer".to_string())
        })?;
        Ok(Self {
            inner: non_null_ptr,
            state: Owned { destructor },
        })
    }

    /// Get the underlying Flux C pointer and assume ownership.
    ///
    /// After calling this method, it is up to the user (or a Flux C API function)
    /// to deallocate the underlying C pointer.
    pub fn into_raw(self) -> *mut T {
        let ptr = self.inner.as_ptr();
        // Tell Rust to not invoke `drop` on `self`.
        // This effectively transfers ownership of the C pointer to the caller.
        std::mem::forget(self);
        ptr
    }
}

impl<'a, T> FluxPtr<T, Borrowed<'a, T>> {
    /// Create a FluxPtr object that borrows the underlying Flux C pointer.
    pub fn create_borrowed(ptr: *mut T) -> Result<Self> {
        let non_null_ptr = NonNull::new(ptr).ok_or_else(|| {
            FluxError::Logic("Cannot create a FluxPtr object from a NULL C pointer".to_string())
        })?;
        Ok(Self {
            inner: non_null_ptr,
            state: Borrowed {
                _marker: PhantomData,
            },
        })
    }
}

impl<T, State: PossiblyDroppablePtr<T>> FluxPtr<T, State> {
    /// Get the underlying Flux C pointer.
    pub fn as_mut_ptr(&self) -> *mut T {
        self.inner.as_ptr()
    }

    // TODO remove this lint once part of the crate actually has logic that
    // differs based on ownership of a Flux C pointer
    /// Check if the underlying pointer is owned or borrowed.
    #[allow(dead_code)]
    pub fn is_owned(&self) -> bool {
        State::IS_OWNED
    }
}
